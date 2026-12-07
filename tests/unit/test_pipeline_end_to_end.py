"""The whole streaming chain, driven from files instead of Kafka.

A stream of JSON lines stands in for the Kafka topic (each line carries the payload and the time
Kafka would have stamped it). The real queries run: raw, clean (de-duplicated), late, reject and the
DLQ persister. The Kafka sink is replaced by a text sink so the persister can read the DLQ messages back.
"""
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.reference import default_reference
from src.streaming.pipeline import reference_frames, start_dlq_persister, start_validation_queries

REFERENCE = default_reference()
NOW = datetime.now(timezone.utc)


def stamp(delta=0.0):
    return (NOW + timedelta(seconds=delta)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def event(device="S01H01", sensor="humidity", unit="%", value=45.0, event_delta=-1.0, **changes):
    site = REFERENCE.devices[device].site_id if device in REFERENCE.devices else "S01"
    base = {"event_id": str(uuid.uuid4()), "device_id": device, "site_id": site, "sensor_type": sensor,
            "value": value, "unit": unit, "event_ts": stamp(event_delta)}
    base.update(changes)
    return base


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("e2e").config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("e2e")
    inbox, lake_dir, dlq_topic = base / "kafka", base / "lake", base / "dlq_topic"
    inbox.mkdir()

    duplicate = event(device="S01C01", sensor="co2", unit="ppm", value=650)
    lines = [
        # (payload text, seconds after NOW that Kafka stamped it)
        (json.dumps(event()), 0),                                                       # clean
        (json.dumps(duplicate), 0), (json.dumps(duplicate), 1),                          # duplicate -> one clean row
        (json.dumps(event(device="S01T01", sensor="temperature", unit="\u00b0C", value=21.5)), 0),   # clean, degree sign
        (json.dumps(event(event_delta=-180.0)), 0),                                      # late: 3 minutes old
        (json.dumps(event(device="S01P01", sensor="power", unit="W", value=9999)), 0), # OUT_OF_RANGE
        (json.dumps(event(unit="W")), 0),                                                # UNIT_MISMATCH
        (json.dumps(event(device="S99T99")), 0),                                       # UNKNOWN_DEVICE
        ("{this is not json", 0),                                                        # INVALID_JSON
    ]
    with (inbox / "batch.jsonl").open("w", encoding="utf-8") as handle:
        for i, (payload, offset) in enumerate(lines):
            handle.write(json.dumps({"payload": payload, "ingest": stamp(offset), "offset": i}) + "\n")

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    schema = "payload string, ingest string, offset long"
    source = (spark.readStream.schema(schema).json(str(inbox))
              .select(F.col("payload").cast("binary").alias("value"), F.lit("iot.sensor.raw").alias("topic"),
                      F.lit(0).alias("partition"), F.col("offset"), F.to_timestamp("ingest").alias("timestamp")))
    devices_df, sensors_df = reference_frames(spark, REFERENCE)

    def reject_writer(dlq, checkpoint_path):
        from src.streaming.pipeline import DLQ_COLUMNS
        (dlq.select(F.to_json(F.struct(*DLQ_COLUMNS)).alias("value")).writeStream.format("text")
         .option("path", str(dlq_topic)).option("checkpointLocation", checkpoint_path)
         .trigger(availableNow=True).start())

    start_validation_queries(source, devices_df, sensors_df, lake_dir, "2 minutes", "10 seconds", 20000,
                             reject_writer, available_now=True)
    for query in list(spark.streams.active):
        query.awaitTermination(60)      # availableNow queries stop when the input is processed

    dlq_in = spark.readStream.schema("value string").text(str(dlq_topic))
    start_dlq_persister(dlq_in, lake_dir, "10 seconds", available_now=True)
    for query in list(spark.streams.active):
        query.awaitTermination(60)
    return lake_dir


def read(spark, lake, layer):
    return spark.read.parquet(str(lake / layer / "sensor_events"))


def test_raw_keeps_every_message_unchanged(spark, lake):
    raw = read(spark, lake, "raw")
    assert raw.count() == 9
    assert {"raw_payload", "kafka_topic", "kafka_partition", "kafka_offset", "ingest_ts", "ingest_date"} == set(raw.columns)
    assert raw.filter(F.col("raw_payload") == "{this is not json").count() == 1


def test_clean_has_the_valid_on_time_events_once_each(spark, lake):
    clean = read(spark, lake, "clean")
    assert clean.columns[:9] == ["event_id", "device_id", "site_id", "sensor_type", "value", "unit",
                                 "event_ts", "ingest_ts", "event_date"] or set(clean.columns) == {
        "event_id", "device_id", "site_id", "sensor_type", "value", "unit", "event_ts", "ingest_ts", "event_date"}
    assert clean.count() == 3                       # humidity, co2 (once), temperature
    assert clean.select("event_id").distinct().count() == 3
    assert {r["unit"] for r in clean.collect()} == {"%", "ppm", "\u00b0C"}


def test_late_events_are_kept_separately_not_dropped(spark, lake):
    late = read(spark, lake, "late")
    assert late.count() == 1
    row = late.collect()[0]
    assert (row["ingest_ts"] - row["event_ts"]).total_seconds() > 120


def test_every_rejected_message_is_in_the_dlq_with_its_reason_and_a_plain_message(spark, lake):
    dlq = read(spark, lake, "dlq")
    reasons = {r["reason_code"]: r for r in dlq.collect()}
    assert set(reasons) == {"OUT_OF_RANGE", "UNIT_MISMATCH", "UNKNOWN_DEVICE", "INVALID_JSON"}
    assert all(r["reason_message"] and r["raw_payload"] and r["kafka_offset"] is not None for r in reasons.values())
    assert reasons["INVALID_JSON"]["event_id"] is None and reasons["INVALID_JSON"]["raw_payload"] == "{this is not json"


def test_nothing_is_lost_or_double_counted(spark, lake):
    clean, late, dlq = (read(spark, lake, n).count() for n in ("clean", "late", "dlq"))
    assert clean + late + dlq + 1 == read(spark, lake, "raw").count()     # +1 = the suppressed duplicate


def test_partitions_follow_the_baseline_layout(lake):
    assert any(p.name.startswith("ingest_date=") for p in (lake / "raw" / "sensor_events").iterdir())
    assert any(p.name.startswith("event_date=") for p in (lake / "clean" / "sensor_events").iterdir())
    assert any(p.name.startswith("received_date=") for p in (lake / "dlq" / "sensor_events").iterdir())
