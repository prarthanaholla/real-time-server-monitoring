"""Replay the dataset into Kafka as if the servers were sending it live."""
import argparse
import json
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

from monitoring_pipeline import config


def load_dataset(path):
    """Read a .csv or .xlsx dataset, sorted by timestamp."""
    path = Path(path)
    df = pd.read_excel(path) if path.suffix.lower() == ".xlsx" else pd.read_csv(path)
    return df.sort_values("ts", kind="stable")


def add_event_times(df, start):
    """Add full UTC timestamps, because the dataset has times but no dates.

    The first reading happens at `start`; the gaps between readings are kept.
    """
    elapsed = pd.to_timedelta(df["ts"].astype(str))
    return df.assign(event_time=start + (elapsed - elapsed.min()))


def default_start(df, speed, now):
    """Choose a start so that the replay's last event happens at about real time."""
    elapsed = pd.to_timedelta(df["ts"].astype(str))
    duration = elapsed.max() - elapsed.min()
    return (now - duration * (1 - 1 / speed)).floor("10s")


def build_messages(row):
    """Split one dataset row into (topic, message) pairs."""
    base = {"ts": row["event_time"].isoformat(), "server_id": str(row["server_id"])}
    return [
        (config.TOPIC_CPU, {**base, "cpu_pct": float(row["cpu_pct"])}),
        (config.TOPIC_MEM, {**base, "mem_pct": float(row["mem_pct"])}),
        (config.TOPIC_NET, {**base, "net_in": float(row["net_in"]),
                            "net_out": float(row["net_out"])}),
        (config.TOPIC_DISK, {**base, "disk_io": float(row["disk_io"])}),
    ]


def replay(producer, df, speed, sleep=time.sleep, clock=time.monotonic):
    """Send all readings, `speed` times faster than they were recorded."""
    began = clock()
    first = df["event_time"].min()
    for event_time, rows in df.groupby("event_time"):
        due = began + (event_time - first).total_seconds() / speed
        sleep(max(0, due - clock()))
        futures = [
            # The key keeps each server's readings in order within a topic.
            producer.send(topic, key=message["server_id"], value=message)
            for _, row in rows.iterrows()
            for topic, message in build_messages(row)
        ]
        # Wait for Kafka to confirm every reading, so that no topic runs ahead of
        # the others and a failed send stops the replay instead of losing data.
        producer.flush()
        for future in futures:
            future.get(timeout=30)


def positive_float(text):
    value = float(text)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be greater than 0")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", default=config.DATASET_PATH,
                        help="path to a .csv or .xlsx dataset")
    parser.add_argument("--speed", type=positive_float, default=30,
                        help="replay speed; 1 is real time (default: 30)")
    args = parser.parse_args()

    df = load_dataset(args.dataset)
    df = add_event_times(df, default_start(df, args.speed, pd.Timestamp.now(tz="UTC")))
    producer = KafkaProducer(
        bootstrap_servers=[config.get_broker()],
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Sending {len(df)} readings at {args.speed:g}x speed.")
    replay(producer, df, args.speed)
    print(f"Done sending {len(df)} readings.")


if __name__ == "__main__":
    main()
