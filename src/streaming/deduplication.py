"""Watermark-bounded event deduplication for the IoT streaming pipeline."""

from pyspark.sql import DataFrame

DEFAULT_WATERMARK = "2 minutes"
EVENT_ID_COLUMN = "event_id"
EVENT_TIMESTAMP_COLUMN = "event_ts"


def deduplicate_events(
    events: DataFrame,
    *,
    watermark: str = DEFAULT_WATERMARK,
) -> DataFrame:
    """Drop repeated event_ids seen within the watermark; the saved state is bounded.

    dropDuplicates(["event_id"]) would keep every event_id it ever saw, because the
    event-time column is not part of its key. dropDuplicatesWithinWatermark lets
    Spark forget an id once the watermark has passed it.
    """
    if EVENT_ID_COLUMN not in events.columns:
        raise ValueError(f"Missing required column: {EVENT_ID_COLUMN}")

    if EVENT_TIMESTAMP_COLUMN not in events.columns:
        raise ValueError(f"Missing required column: {EVENT_TIMESTAMP_COLUMN}")

    if not events.isStreaming:
        raise ValueError("deduplicate_events requires a streaming DataFrame")

    if not isinstance(watermark, str) or not watermark.strip():
        raise ValueError("watermark must be a non-empty Spark duration string")

    return (
        events.withWatermark(EVENT_TIMESTAMP_COLUMN, watermark)
        .dropDuplicatesWithinWatermark([EVENT_ID_COLUMN])
    )
