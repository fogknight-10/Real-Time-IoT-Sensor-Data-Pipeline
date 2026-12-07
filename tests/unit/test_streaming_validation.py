"""Spark validation parity tests.

Runs every case in tests/fixtures/contract_test_cases.jsonl through the Spark
validation logic in src/streaming/pipeline.py and checks the reason code
against the contract fixture. This is the test that guards the Spark path;
the Python validator has its own tests in test_event_processing.py.

All 38 contract fixtures plus the extra raw payloads must give exactly the reason code the
contract expects. Python/Spark agreement on combinations of faults is tested separately in
test_validator_parity.py.
"""
import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.reference import load_reference
from src.streaming.pipeline import _validated_stream, reference_frames

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "contract_test_cases.jsonl"




def _load_cases():
    cases = []
    for line in FIXTURES.read_text(encoding="utf-8-sig").splitlines():
        if line.strip():
            c = json.loads(line)
            cases.append((c["case"], c["reason_code"], json.dumps(c["event"], ensure_ascii=False)))
    # Raw payloads that are not event objects at all.
    cases.append(("raw_malformed_json", "INVALID_JSON", "{not json"))
    cases.append(("raw_json_array", "WRONG_TYPE", "[1, 2]"))
    # Unusual input found while studying unexpected errors (see docs).
    good = json.loads([json.dumps(c["event"]) for c in [json.loads(l) for l in FIXTURES.read_text(encoding="utf-8-sig").splitlines() if l.strip()] if c["case"] == "valid_humidity"][0])
    cases.append(("event_id_trailing_newline", "BAD_EVENT_ID", json.dumps({**good, "event_id": good["event_id"] + "\n"})))
    cases.append(("event_ts_trailing_newline", "BAD_TIMESTAMP", json.dumps({**good, "event_ts": good["event_ts"] + "\n"})))
    cases.append(("deeply_nested_json", "INVALID_JSON", "[" * 5000))
    return cases


CASES = _load_cases()


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("validation-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def results(spark):
    df = spark.createDataFrame([(p,) for _, _, p in CASES], ["v"])
    raw = df.select(
        F.col("v").cast("binary").alias("value"),
        F.lit("sensor.events").alias("topic"),
        F.lit(0).alias("partition"),
        F.lit(0).cast("long").alias("offset"),
        F.current_timestamp().alias("timestamp"),
    )
    devices_df, sensors_df = reference_frames(spark, load_reference())
    rows = _validated_stream(raw, devices_df, sensors_df).select("raw_payload", "reason_code").collect()
    return {r["raw_payload"]: r["reason_code"] for r in rows}


@pytest.mark.parametrize("case,expected,payload", CASES, ids=[c[0] for c in CASES])
def test_spark_reason_code_matches_contract(case, expected, payload, results, request):
    # Duplicate fixtures are valid events; deduplication is tested separately.
    assert results[payload] == expected


def test_temperature_unit_is_degree_celsius(results):
    """Regression: the unit literal was once saved as '?C', rejecting every real reading."""
    ok = [p for case, _, p in CASES if case == "valid_temperature"][0]
    assert json.loads(ok)["unit"] == "\u00b0C"
    assert results[ok] is None


def test_malformed_timestamp_does_not_crash_the_query(results):
    """Regression: to_timestamp() raises under ANSI mode; try_to_timestamp() returns null."""
    text_ts = [p for case, _, p in CASES if case == "timestamp_text"][0]
    assert results[text_ts] == "BAD_TIMESTAMP"


def test_dlq_records_get_a_plain_message_for_every_reason_code(spark):
    from src.common.errors import DEFAULT_REASON_MESSAGE, REASON_MESSAGES
    from src.streaming.pipeline import _reason_message_column

    codes = list(REASON_MESSAGES) + ["SOMETHING_NEW"]
    rows = spark.createDataFrame([(c,) for c in codes], ["reason_code"]).select(
        "reason_code", _reason_message_column()).collect()
    got = {r["reason_code"]: r["reason_message"] for r in rows}
    for code, message in REASON_MESSAGES.items():
        assert got[code] == message
    assert got["SOMETHING_NEW"] == DEFAULT_REASON_MESSAGE      # never null
