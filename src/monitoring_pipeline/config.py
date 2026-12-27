"""Shared settings: paths, topics, window sizes, broker address and thresholds."""
import json
import os
from pathlib import Path

# The project root is the current directory unless PIPELINE_HOME says otherwise.
PROJECT_ROOT = Path(os.environ.get("PIPELINE_HOME", ".")).resolve()

DATASET_PATH = PROJECT_ROOT / "data" / "dataset.csv"
THRESHOLDS_PATH = PROJECT_ROOT / "config" / "thresholds.json"
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", str(PROJECT_ROOT / "checkpoints"))

TOPIC_CPU = "topic-cpu"
TOPIC_MEM = "topic-mem"
TOPIC_NET = "topic-net"
TOPIC_DISK = "topic-disk"
TOPICS = (TOPIC_CPU, TOPIC_MEM, TOPIC_NET, TOPIC_DISK)

WINDOW_SECONDS = 30
SLIDE_SECONDS = 10
# How long, in event time, a window waits for late data before it is final.
WATERMARK_SECONDS = 30


def get_broker():
    """Return the Kafka broker address from the KAFKA_BROKER variable."""
    broker = os.environ.get("KAFKA_BROKER")
    if not broker:
        raise SystemExit(
            "KAFKA_BROKER is not set. Set it to your broker address, "
            "for example localhost:9092."
        )
    return broker


def load_thresholds(path=THRESHOLDS_PATH):
    with open(path, encoding="utf-8") as f:
        return json.load(f)
