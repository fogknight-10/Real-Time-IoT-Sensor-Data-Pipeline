"""Daily pipeline counters from the lake layers (decision D31). The streaming job does not count."""
import os
from datetime import date

from pyspark.sql import functions as F

from src.data_quality.extra_fields import extra_field_condition

INSERT_METRIC = "INSERT INTO ops.pipeline_metric (metric_ts, metric_name, metric_value, dimension) VALUES (SYSUTCDATETIME(), ?, ?, ?)"


def _layer(spark, lake, name):
    path = lake / name / "sensor_events"
    return spark.read.parquet(str(path)) if os.path.isdir(path) else None


def compute_metrics(spark, lake, day: date) -> dict:
    """Counts for one ingest day. Run it after the pipeline has caught up."""
    iso = F.lit(day.isoformat()).cast("date")
    raw = _layer(spark, lake, "raw")
    clean, late, dlq = (_layer(spark, lake, n) for n in ("clean", "late", "dlq"))
    raw_day = raw.filter(F.col("ingest_date") == iso) if raw is not None else None
    raw_rows = raw_day.count() if raw_day is not None else 0
    clean_rows = clean.filter(F.to_date("ingest_ts") == iso).count() if clean is not None else 0
    late_rows = late.filter(F.to_date("ingest_ts") == iso).count() if late is not None else 0
    dlq_rows = dlq.filter(F.col("received_date") == iso).count() if dlq is not None else 0
    extra = 0
    if raw_day is not None and raw_rows:
        extra = raw_day.filter(extra_field_condition("raw_payload")).count()
    return {
        "raw_rows": raw_rows,
        "valid_rows": clean_rows + late_rows,
        "late_events": late_rows,
        "dlq_rows": dlq_rows,
        # every raw message ends as a clean row, a late row, a dead letter, or a duplicate that was dropped
        "duplicates_dropped": raw_rows - clean_rows - late_rows - dlq_rows,
        "extra_fields_dropped": extra,
    }


def write_metrics(conn, metrics: dict, day: date):
    cursor = conn.cursor()
    for name, value in metrics.items():
        cursor.execute(INSERT_METRIC, name, int(value), day.isoformat())
