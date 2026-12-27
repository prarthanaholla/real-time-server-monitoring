"""Spark logic: turn Kafka messages into windowed metrics with alert labels.

These functions work on both streaming and ordinary DataFrames, so they can be
tested without Kafka.
"""
from pyspark.sql.functions import avg, col, from_json, lit, when, window
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import sum as spark_sum

from monitoring_pipeline import config

MESSAGE_SCHEMA = (
    "ts timestamp, server_id string, cpu_pct double, mem_pct double, "
    "net_in double, net_out double, disk_io double"
)


def parse_messages(raw):
    """Parse JSON from the `value` column, dropping unreadable messages."""
    return (
        raw.select(from_json(col("value").cast("string"), MESSAGE_SCHEMA).alias("m"))
        .select("m.*")
        .where(col("ts").isNotNull() & col("server_id").isNotNull())
    )


def label(first_high, second_high, both, only_first, only_second):
    """Name the problem, given whether each of two metrics is too high.

    A condition is null when the window has no readings for that metric.
    """
    return (
        when(first_high.isNull() | second_high.isNull(), lit("Missing data"))
        .when(first_high & second_high, lit(both))
        .when(first_high, lit(only_first))
        .when(second_high, lit(only_second))
        .otherwise(lit("Normal"))
    )


def window_metrics(readings, thresholds):
    """Summarise each server over sliding windows and label any problems.

    Each message carries one kind of metric. The aggregates skip nulls, so all
    four topics can be combined in one pass without joining streams.

    CPU and memory alert on the window's average. Network and disk readings are
    spiky, so they alert only when several readings in the window are too high.
    """
    net_limit, disk_limit = thresholds["net_in_threshold"], thresholds["disk_io_threshold"]
    needed = thresholds["min_high_readings"]
    windows = (
        readings
        .withWatermark("ts", f"{config.WATERMARK_SECONDS} seconds")
        .groupBy("server_id", window(col("ts"), f"{config.WINDOW_SECONDS} seconds",
                                     f"{config.SLIDE_SECONDS} seconds"))
        .agg(avg("cpu_pct").alias("avg_cpu"), avg("mem_pct").alias("avg_mem"),
             spark_max("net_in").alias("max_net_in"),
             spark_max("disk_io").alias("max_disk_io"),
             spark_sum((col("net_in") > net_limit).cast("int")).alias("net_high_readings"),
             spark_sum((col("disk_io") > disk_limit).cast("int")).alias("disk_high_readings"))
    )
    return windows.select(
        "server_id",
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "avg_cpu", "avg_mem", "max_net_in", "max_disk_io",
        "net_high_readings", "disk_high_readings",
        label(col("avg_cpu") > thresholds["cpu_threshold"],
              col("avg_mem") > thresholds["mem_threshold"],
              "High CPU + Memory stress", "CPU spike suspected",
              "Memory saturation suspected").alias("cpu_mem_alert"),
        label(col("net_high_readings") >= needed,
              col("disk_high_readings") >= needed,
              "Network flood + Disk thrash suspected", "Possible DDoS",
              "Disk thrash suspected").alias("net_disk_alert"),
    )
