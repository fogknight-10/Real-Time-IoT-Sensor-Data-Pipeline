import pytest
from pyspark.sql import SparkSession

from src.streaming.deduplication import DEFAULT_WATERMARK, deduplicate_events


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("deduplication-unit-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_default_watermark_is_two_minutes():
    assert DEFAULT_WATERMARK == "2 minutes"


def test_rejects_batch_dataframe(spark):
    batch = spark.createDataFrame(
        [("event-1", "2026-10-24 12:00:00")],
        ["event_id", "event_ts"],
    )
    with pytest.raises(ValueError, match="requires a streaming DataFrame"):
        deduplicate_events(batch)


def test_rejects_missing_event_id(spark):
    stream = (
        spark.readStream.format("rate")
        .option("rowsPerSecond", 1)
        .load()
        .selectExpr("timestamp AS event_ts")
    )
    with pytest.raises(ValueError, match="event_id"):
        deduplicate_events(stream)


def test_rejects_missing_event_timestamp(spark):
    stream = (
        spark.readStream.format("rate")
        .option("rowsPerSecond", 1)
        .load()
        .selectExpr("CAST(value AS STRING) AS event_id")
    )
    with pytest.raises(ValueError, match="event_ts"):
        deduplicate_events(stream)


def test_rejects_empty_watermark(spark):
    stream = (
        spark.readStream.format("rate")
        .option("rowsPerSecond", 1)
        .load()
        .selectExpr(
            "CAST(value AS STRING) AS event_id",
            "timestamp AS event_ts",
        )
    )
    with pytest.raises(ValueError, match="watermark"):
        deduplicate_events(stream, watermark=" ")
