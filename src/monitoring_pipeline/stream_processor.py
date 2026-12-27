"""Spark Structured Streaming job: Kafka -> windowed alerts -> PostgreSQL."""
from datetime import timezone

from pyspark.sql import SparkSession

from monitoring_pipeline import config, store
from monitoring_pipeline.transforms import parse_messages, window_metrics


def to_record(row):
    """Convert a Spark row to a tuple with explicit UTC timestamps."""
    record = row.asDict()
    for name in ("window_start", "window_end"):
        record[name] = record[name].astimezone(timezone.utc)
    return tuple(record[name] for name in store.COLUMNS)


def save_batch(batch, batch_id):
    """Save one micro-batch.

    If the job stops after saving but before Spark records the batch as done,
    Spark runs the batch again. The upsert makes that harmless.
    """
    # Only finished windows arrive here, so a batch is small enough to collect.
    rows = [to_record(row) for row in batch.collect()]
    store.save_windows(rows)
    if rows:
        print(f"Batch {batch_id}: saved {len(rows)} windows.", flush=True)


def main():
    spark = (
        SparkSession.builder.appName("MonitoringStream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.get_broker())
        .option("subscribe", ",".join(config.TOPICS))
        .option("startingOffsets", "earliest")
        .load()
    )
    query = (
        window_metrics(parse_messages(messages), config.load_thresholds())
        .writeStream.outputMode("append")  # emit each window once, when it is final
        .option("checkpointLocation", config.CHECKPOINT_DIR)
        .trigger(processingTime="2 seconds")
        .foreachBatch(save_batch)
        .start()
    )
    print("Stream processor started.", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
