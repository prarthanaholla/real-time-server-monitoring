import json

import pytest
from pyspark.sql import SparkSession

from monitoring_pipeline.transforms import parse_messages, window_metrics

THRESHOLDS = {"cpu_threshold": 90, "mem_threshold": 70,
              "net_in_threshold": 1000, "disk_io_threshold": 500, "min_high_readings": 1}


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield session
    session.stop()


def message(server, second=0, **metrics):
    return json.dumps({"ts": f"2026-01-01T10:00:{second:02}+00:00", "server_id": server, **metrics})


def messages_for(server, cpu, mem, net, disk):
    """One reading, split into the four messages the producer would send."""
    return [message(server, cpu_pct=cpu), message(server, mem_pct=mem),
            message(server, net_in=net, net_out=0), message(server, disk_io=disk)]


def run(spark, tmp_path, lines, thresholds=THRESHOLDS):
    path = tmp_path / "messages.txt"
    path.write_text("\n".join(lines))
    return window_metrics(parse_messages(spark.read.text(str(path))), thresholds).collect()


def test_alert_labels(spark, tmp_path):
    rows = run(spark, tmp_path, [
        *messages_for("both", 95, 80, 2000, 900),
        *messages_for("first", 95, 1, 2000, 1),
        *messages_for("second", 1, 80, 1, 900),
        *messages_for("ok", 90, 70, 1000, 500),  # exactly on the limit is normal
        message("partial", cpu_pct=95),
    ])
    assert len(rows) == 15  # each reading falls in three sliding windows
    assert {r.server_id: (r.cpu_mem_alert, r.net_disk_alert) for r in rows} == {
        "both": ("High CPU + Memory stress", "Network flood + Disk thrash suspected"),
        "first": ("CPU spike suspected", "Possible DDoS"),
        "second": ("Memory saturation suspected", "Disk thrash suspected"),
        "ok": ("Normal", "Normal"),
        "partial": ("Missing data", "Missing data"),
    }


def test_averages_maximums_and_bad_messages(spark, tmp_path):
    rows = run(spark, tmp_path, [
        "not json", "{}",
        *[message("s", second, **{metric: value})
          for second, value in ((0, 10), (5, 20))
          for metric in ("cpu_pct", "mem_pct", "net_in", "disk_io")],
    ])
    assert {(r.avg_cpu, r.avg_mem, r.max_net_in, r.max_disk_io) for r in rows} == {
        (15.0, 15.0, 20.0, 20.0)}


def test_network_and_disk_need_several_high_readings(spark, tmp_path):
    lines = []
    for server, high_count in (("spike", 2), ("sustained", 3)):
        for reading in range(6):
            net = 2000 if reading < high_count else 1
            lines += [message(server, reading * 5, net_in=net), message(server, reading * 5, disk_io=1)]
    rows = run(spark, tmp_path, lines, {**THRESHOLDS, "min_high_readings": 3})
    full = {r.server_id: r for r in rows if r.window_start.second == 0}
    assert (full["spike"].net_high_readings, full["spike"].net_disk_alert) == (2, "Normal")
    assert (full["sustained"].net_high_readings, full["sustained"].net_disk_alert) == (
        3, "Possible DDoS")
