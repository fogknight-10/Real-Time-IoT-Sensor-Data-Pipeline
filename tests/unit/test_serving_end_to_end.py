"""The streaming job's SQL path, driven from files, with a recording writer instead of SQL Server."""
import json
import re
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.reference import default_reference
from src.streaming.pipeline import (DLQ_COLUMNS, reference_frames, start_dlq_persister, start_validation_queries)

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


class RecordingWriter:
    def __init__(self):
        self.facts, self.dlq = [], []

    def write_facts(self, rows):
        self.facts.extend(rows)

    def write_dlq(self, rows):
        self.dlq.extend(rows)


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    spark = (SparkSession.builder.master("local[2]").appName("serving-e2e").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    base = tmp_path_factory.mktemp("serving")
    inbox, lake, dlq_topic = base / "kafka", base / "lake", base / "dlq_topic"
    inbox.mkdir()
    dup = event(device="S01C01", sensor="co2", unit="ppm", value=650)
    lines = [
        (json.dumps(event()), 0),
        (json.dumps(dup), 0), (json.dumps(dup), 1),                                    # duplicate: one fact
        (json.dumps(event(device="S01T01", sensor="temperature", unit="\u00b0C", value=21.5)), 0),
        (json.dumps(event(event_delta=-180.0)), 0),                                    # late
        (json.dumps(event(device="S01P01", sensor="power", unit="W", value=9999)), 0), # OUT_OF_RANGE
        (json.dumps(event(unit="W")), 0),                                              # UNIT_MISMATCH
        ("{this is not json", 0),                                                      # INVALID_JSON
    ]
    with (inbox / "batch.jsonl").open("w", encoding="utf-8") as handle:
        for i, (payload, offset) in enumerate(lines):
            handle.write(json.dumps({"payload": payload, "ingest": stamp(offset), "offset": i}) + "\n")
    source = (spark.readStream.schema("payload string, ingest string, offset long").json(str(inbox))
              .select(F.col("payload").cast("binary").alias("value"), F.lit("iot.sensor.raw").alias("topic"),
                      F.lit(0).alias("partition"), F.col("offset"), F.to_timestamp("ingest").alias("timestamp")))
    devices_df, sensors_df = reference_frames(spark, REFERENCE)
    writer = RecordingWriter()

    def reject_writer(dlq, checkpoint_path):
        (dlq.select(F.to_json(F.struct(*DLQ_COLUMNS)).alias("value")).writeStream.format("text")
         .option("path", str(dlq_topic)).option("checkpointLocation", checkpoint_path)
         .trigger(availableNow=True).start())

    start_validation_queries(source, devices_df, sensors_df, lake, "2 minutes", "10 seconds", 20000, reject_writer,
                             available_now=True, sql_writer=writer)
    for query in list(spark.streams.active):
        query.awaitTermination(90)
    start_dlq_persister(spark.readStream.schema("value string").text(str(dlq_topic)), lake, "10 seconds",
                        available_now=True, sql_writer=writer)
    for query in list(spark.streams.active):
        query.awaitTermination(90)
    yield writer, lines
    spark.stop()


def test_facts_reach_the_writer_once_each_with_the_late_flag(run):
    writer, _ = run
    assert len(writer.facts) == 4                                  # humidity, co2 (once), temperature, late humidity
    assert sorted(r[5] for r in writer.facts) == [0, 0, 0, 1]      # one late
    assert len({r[0] for r in writer.facts}) == 4                  # event ids are unique


def test_times_are_utc_text_sql_server_can_cast_and_values_are_numbers(run):
    writer, _ = run
    for event_id, device_id, event_ts, ingest_ts, value, is_late in writer.facts:
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}", event_ts), event_ts
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}", ingest_ts), ingest_ts
        assert isinstance(value, float) and device_id in REFERENCE.devices
    humidity_times = [r[2] for r in writer.facts if r[1] == "S01H01"]
    assert all(t[:10] == NOW.strftime("%Y-%m-%d") or t[:10] in (
        (NOW - timedelta(days=1)).strftime("%Y-%m-%d"), (NOW + timedelta(days=1)).strftime("%Y-%m-%d")) for t in humidity_times)


def test_dead_letters_reach_the_writer_with_partition_and_offset(run):
    writer, lines = run
    assert len(writer.dlq) == 3
    by_reason = {r[0]: r for r in writer.dlq}
    assert set(by_reason) == {"OUT_OF_RANGE", "UNIT_MISMATCH", "INVALID_JSON"}
    code, message, event_id, payload, truncated, partition, offset, received = by_reason["INVALID_JSON"]
    assert message and payload == "{this is not json" and event_id is None and truncated == 0
    assert partition == 0 and offset == len(lines) - 1
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}", received)
    assert len(by_reason["OUT_OF_RANGE"]) == len(DLQ_COLUMNS)
