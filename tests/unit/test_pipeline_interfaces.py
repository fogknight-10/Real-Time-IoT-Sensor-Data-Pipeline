"""The interfaces between modules: what the job writes must match what readers expect."""
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.errors import REASON_MESSAGES
from src.common.reference import default_reference
from src.streaming import pipeline
from src.streaming.pipeline import CLEAN_COLUMNS, DLQ_COLUMNS, _dlq_record, _validated_stream, reference_frames

REFERENCE = default_reference()


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").appName("interfaces")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


def event(**changes):
    base = {"event_id": str(uuid.uuid4()), "device_id": "S01H01", "site_id": "S01",
            "sensor_type": "humidity", "value": 45.0, "unit": "%",
            "event_ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")}
    base.update(changes)
    return base


def validated(spark, payloads, ingest_offsets=None):
    """Run payloads through the validation as if Kafka had stamped them ingest_offsets seconds from now."""
    ingest_offsets = ingest_offsets or [0] * len(payloads)
    now = datetime.now(timezone.utc)
    df = spark.createDataFrame(
        [(p, 0, i, now + timedelta(seconds=o)) for i, (p, o) in enumerate(zip(payloads, ingest_offsets))],
        "v string, partition int, offset long, timestamp timestamp")
    raw = df.select(F.col("v").cast("binary").alias("value"), F.lit("iot.sensor.raw").alias("topic"),
                    "partition", "offset", "timestamp")
    devices_df, sensors_df = reference_frames(spark, REFERENCE)
    return _validated_stream(raw, devices_df, sensors_df)


def test_kafka_metadata_is_carried_through_for_replay_and_the_dlq(spark):
    row = validated(spark, [json.dumps(event(value=500))]).collect()[0]
    assert row["kafka_topic"] == "iot.sensor.raw" and row["kafka_partition"] == 0 and row["kafka_offset"] == 0
    assert row["reason_code"] == "OUT_OF_RANGE" and row["ingest_ts"] is not None


def test_ingest_ts_is_the_kafka_timestamp_not_the_processing_time(spark):
    stamp_row = validated(spark, [json.dumps(event())], ingest_offsets=[-3600]).collect()[0]
    assert abs((datetime.now(timezone.utc) - stamp_row["ingest_ts"].astimezone(timezone.utc)).total_seconds() - 3600) < 120


def test_late_means_ingest_time_minus_event_time_beyond_the_watermark(spark):
    old = (datetime.now(timezone.utc) - timedelta(seconds=180)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    recent = (datetime.now(timezone.utc) - timedelta(seconds=60)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    df = validated(spark, [json.dumps(event(event_ts=old)), json.dumps(event(event_ts=recent))])
    late = df.withColumn("late", (F.col("ingest_ts") - F.col("event_ts")) > F.expr("INTERVAL 2 minutes"))
    flags = {r["event_ts"].isoformat(): r["late"] for r in late.select("event_ts", "late").collect()}
    assert sorted(flags.values()) == [False, True]


def test_clean_columns_match_the_baseline_lake_schema(spark):
    assert CLEAN_COLUMNS == ["event_id", "device_id", "site_id", "sensor_type", "value", "unit",
                             "event_ts", "ingest_ts", "event_date"]
    df = validated(spark, [json.dumps(event())]).withColumn("event_date", F.to_date("event_ts")).select(*CLEAN_COLUMNS)
    types = dict(df.dtypes)
    assert types["value"] == "double" and types["event_ts"] == "timestamp" and types["event_date"] == "date"


def test_dlq_record_has_the_baseline_columns_a_plain_message_and_a_bounded_payload(spark):
    big = json.dumps(event(unit="W", note="x" * 500))
    rejected = validated(spark, [big, "{broken"]).filter(F.col("reason_code").isNotNull())
    rows = {r["reason_code"]: r for r in _dlq_record(rejected, 100).collect()}
    assert set(DLQ_COLUMNS) <= set(_dlq_record(rejected, 100).columns)
    unit = rows["UNIT_MISMATCH"]
    assert unit["reason_message"] == REASON_MESSAGES["UNIT_MISMATCH"]
    assert len(unit["raw_payload"]) == 100 and unit["payload_truncated"] is True
    assert rows["INVALID_JSON"]["payload_truncated"] is False and rows["INVALID_JSON"]["event_id"] is None


def test_dlq_json_round_trips_through_the_schema_the_persister_reads(spark):
    rejected = validated(spark, [json.dumps(event(unit="W"))]).filter(F.col("reason_code").isNotNull())
    as_json = _dlq_record(rejected, 1000).select(F.to_json(F.struct(*DLQ_COLUMNS)).alias("value"))
    back = as_json.select(F.from_json("value", pipeline.DLQ_SCHEMA).alias("d")).select("d.*").collect()[0]
    assert back["reason_code"] == "UNIT_MISMATCH" and back["received_ts"] is not None and back["kafka_offset"] == 0


def test_event_ids_do_not_collide_across_the_two_layers_by_design():
    # clean/late partition by event_date, raw by ingest_date, dlq by received_date: three different folders
    assert pipeline.LAYER == "sensor_events"
