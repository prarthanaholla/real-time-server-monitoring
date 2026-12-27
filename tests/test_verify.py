import pandas as pd

from monitoring_pipeline.verify import compare

GOOD = pd.DataFrame([
    {"server_id": "s", "start": start, "avg_cpu": 1.0, "avg_mem": 2.0, "max_net_in": 3.0,
     "max_disk_io": 4.0, "net_high_readings": 0, "disk_high_readings": 0,
     "cpu_mem_alert": "Normal", "net_disk_alert": "Normal"}
    for start in (0, 10)])


def test_matching_results_have_no_problems():
    assert compare(GOOD, GOOD) == []


def test_every_kind_of_problem_is_reported():
    assert compare(GOOD.iloc[:1], GOOD) == ["1 missing windows"]
    assert compare(GOOD, GOOD.iloc[:1]) == ["1 unexpected windows"]
    assert compare(GOOD.assign(avg_cpu=[1.0, 9.0]), GOOD) == ["1 wrong windows"]
    assert compare(GOOD.assign(net_disk_alert=["Normal", "x"]), GOOD) == ["1 wrong windows"]
