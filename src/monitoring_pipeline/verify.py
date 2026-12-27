"""Check PostgreSQL against results recalculated from the dataset with pandas.

Run it after a full replay into an empty database.
"""
import argparse
import time
from contextlib import closing

import numpy as np
import pandas as pd

from monitoring_pipeline import config, store
from monitoring_pipeline.producer import add_event_times, load_dataset

VALUES = ["avg_cpu", "avg_mem", "max_net_in", "max_disk_io",
          "net_high_readings", "disk_high_readings"]
ALERTS = ["cpu_mem_alert", "net_disk_alert"]


def expected_windows(df, thresholds):
    """Recalculate every window that should be final when the replay ends."""
    epoch = pd.Timestamp("1970-01-01", tz="UTC")
    seconds = (df["event_time"] - epoch) // pd.Timedelta("1s")
    last_start = seconds // config.SLIDE_SECONDS * config.SLIDE_SECONDS
    offsets = range(0, config.WINDOW_SECONDS, config.SLIDE_SECONDS)
    df = df.assign(net_high=df["net_in"] > thresholds["net_in_threshold"],
                   disk_high=df["disk_io"] > thresholds["disk_io_threshold"])
    copies = pd.concat([df.assign(start=last_start - offset) for offset in offsets])
    out = copies.groupby(["server_id", "start"], as_index=False).agg(
        avg_cpu=("cpu_pct", "mean"), avg_mem=("mem_pct", "mean"),
        max_net_in=("net_in", "max"), max_disk_io=("disk_io", "max"),
        net_high_readings=("net_high", "sum"), disk_high_readings=("disk_high", "sum"))
    # Later windows stay open: they would close only if more data arrived.
    out = out[out["start"] + config.WINDOW_SECONDS <= seconds.max() - config.WATERMARK_SECONDS]

    def labels(a_high, b_high, names):
        return np.select([a_high & b_high, a_high, b_high], names, "Normal")

    out["cpu_mem_alert"] = labels(
        out["avg_cpu"] > thresholds["cpu_threshold"], out["avg_mem"] > thresholds["mem_threshold"],
        ["High CPU + Memory stress", "CPU spike suspected", "Memory saturation suspected"])
    out["net_disk_alert"] = labels(
        out["net_high_readings"] >= thresholds["min_high_readings"],
        out["disk_high_readings"] >= thresholds["min_high_readings"],
        ["Network flood + Disk thrash suspected", "Possible DDoS", "Disk thrash suspected"])
    return out


def compare(actual, expected):
    """Return a list of problems; an empty list means everything matches."""
    merged = expected.merge(actual, on=["server_id", "start"], how="outer",
                            suffixes=("_want", "_got"), indicator="found")
    missing = (merged["found"] == "left_only").sum()
    unexpected = (merged["found"] == "right_only").sum()
    both = merged[merged["found"] == "both"]
    wrong = pd.Series(False, index=both.index)
    for name in VALUES:
        wrong |= ~np.isclose(both[f"{name}_want"].astype(float), both[f"{name}_got"].astype(float))
    for name in ALERTS:
        wrong |= both[f"{name}_want"] != both[f"{name}_got"]
    counts = {"missing": missing, "unexpected": unexpected, "wrong": wrong.sum()}
    return [f"{count} {kind} windows" for kind, count in counts.items() if count]


def read_windows():
    names = ["server_id", "start", *VALUES, *ALERTS]
    query = (f"SELECT server_id, extract(epoch FROM window_start)::bigint, "
             f"{', '.join(VALUES + ALERTS)} FROM window_metrics")
    with closing(store.connect()) as connection, connection.cursor() as cursor:
        cursor.execute(query)
        return pd.DataFrame(cursor.fetchall(), columns=names)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=90,
                        help="seconds to wait for processing to finish (default: 90)")
    args = parser.parse_args()
    df = load_dataset(config.DATASET_PATH)
    thresholds = config.load_thresholds()
    deadline = time.monotonic() + args.timeout
    while True:
        actual = read_windows()
        problems = ["no results"]
        if len(actual):
            # The first reading falls in the last slide of the earliest window.
            first = actual["start"].min() + config.WINDOW_SECONDS - config.SLIDE_SECONDS
            expected = expected_windows(
                add_event_times(df, pd.Timestamp(first, unit="s", tz="UTC")), thresholds)
            problems = compare(actual, expected)
        if not problems or time.monotonic() > deadline:
            break
        time.sleep(2)
    if problems:
        raise SystemExit("Check FAILED: " + ", ".join(problems))
    flagged = {name: f"{(actual[name] != 'Normal').mean():.1%}" for name in ALERTS}
    print(f"Check passed: all {len(actual)} windows are present once and correct.")
    print(f"Windows flagged: CPU/memory {flagged['cpu_mem_alert']}, "
          f"network/disk {flagged['net_disk_alert']}.")


if __name__ == "__main__":
    main()
