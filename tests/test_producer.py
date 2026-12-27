import pandas as pd
import pytest

from monitoring_pipeline import producer

ROW = {"ts": "20:52:00", "server_id": "server_1", "cpu_pct": 1, "mem_pct": 2,
       "net_in": 3, "net_out": 4, "disk_io": 5}
START = pd.Timestamp("2026-01-01 10:00:00", tz="UTC")


class FakeFuture:
    def __init__(self, error=None):
        self.error = error

    def get(self, timeout):
        if self.error:
            raise self.error


class FakeProducer:
    def __init__(self, error=None):
        self.sent, self.flushes, self.error = [], 0, error

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))
        return FakeFuture(self.error)

    def flush(self):
        self.flushes += 1


def readings():
    return producer.add_event_times(pd.DataFrame([ROW, {**ROW, "ts": "20:52:05"}]), START)


def test_row_is_split_across_topics():
    base = {"ts": "2026-01-01T10:00:00+00:00", "server_id": "server_1"}
    assert producer.build_messages(readings().iloc[0]) == [
        ("topic-cpu", {**base, "cpu_pct": 1.0}),
        ("topic-mem", {**base, "mem_pct": 2.0}),
        ("topic-net", {**base, "net_in": 3.0, "net_out": 4.0}),
        ("topic-disk", {**base, "disk_io": 5.0}),
    ]


def test_replay_keeps_order_and_scales_gaps():
    fake, waits = FakeProducer(), []
    producer.replay(fake, readings(), speed=10, sleep=waits.append, clock=lambda: 0)
    assert waits == [0, 0.5]  # 5 seconds at 10x speed
    assert fake.flushes == 2
    assert [m["ts"][-14:-6] for _, _, m in fake.sent] == ["10:00:00"] * 4 + ["10:00:05"] * 4
    assert {key for _, key, _ in fake.sent} == {"server_1"}


def test_failed_send_stops_the_replay():
    with pytest.raises(RuntimeError):
        producer.replay(FakeProducer(RuntimeError("broker down")), readings(), speed=1000)


def test_replay_ends_at_about_the_current_time():
    df = pd.DataFrame({"ts": ["20:00:00", "21:00:00"]})
    # One hour at 60x takes a minute, so events start 59 minutes ago.
    assert producer.default_start(df, 60, START) == START - pd.Timedelta("59min")
    assert producer.default_start(df, 1, START) == START


def test_csv_dataset_is_sorted(tmp_path):
    path = tmp_path / "data.csv"
    pd.DataFrame([{**ROW, "ts": "20:52:05"}, ROW]).to_csv(path, index=False)
    assert list(producer.load_dataset(path)["ts"]) == ["20:52:00", "20:52:05"]
