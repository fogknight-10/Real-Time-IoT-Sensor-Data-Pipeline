"""The Python validator and the Spark job must agree on every payload, and both must follow the rule order.

Single faults, then every pair of faults. For a pair, the reason code must be the one whose
check comes first in the ordered list (baseline section 9), whichever validator is asked.
"""
import itertools
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.reference import default_reference
from src.streaming.event_processing import process_event_payload
from src.streaming.pipeline import _validated_stream, reference_frames

REFERENCE = default_reference()
REGISTRY = REFERENCE.active_devices()

# Rule order, first check first (src/data_quality/event_validation.py). WRONG_TYPE here is the
# field-level check; 'payload is not an object' is checked earlier and is tested on its own.
ORDER = [
    "INVALID_JSON", "MISSING_FIELD", "NULL_VALUE", "WRONG_TYPE", "BAD_EVENT_ID",
    "SCHEMA_VALIDATION_ERROR", "BAD_TIMESTAMP", "FUTURE_TIMESTAMP", "UNKNOWN_SENSOR_TYPE",
    "UNKNOWN_DEVICE", "SITE_MISMATCH", "SENSOR_TYPE_MISMATCH", "UNIT_MISMATCH", "OUT_OF_RANGE",
]


def now_text(delta=0.0):
    moment = datetime.now(timezone.utc) + timedelta(seconds=delta)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def good():
    # S01H01 is a humidity sensor at S01
    return {"event_id": str(uuid.uuid4()), "device_id": "S01H01", "site_id": "S01",
            "sensor_type": "humidity", "value": 45.0, "unit": "%", "event_ts": now_text()}


def without(field):
    return lambda e: {k: v for k, v in e.items() if k != field}


def setting(**changes):
    return lambda e: {**e, **changes}


# name -> (mutation, the fields it touches, the reason code it causes on its own)
FAULTS = {
    "missing_value": (without("value"), ("value",), "MISSING_FIELD"),
    "missing_unit": (without("unit"), ("unit",), "MISSING_FIELD"),
    "null_device": (setting(device_id=None), ("device_id",), "NULL_VALUE"),
    "null_ts": (setting(event_ts=None), ("event_ts",), "NULL_VALUE"),
    "device_number": (setting(device_id=123), ("device_id",), "WRONG_TYPE"),
    "unit_number": (setting(unit=5), ("unit",), "WRONG_TYPE"),
    "value_string": (setting(value="45.0"), ("value",), "WRONG_TYPE"),
    "value_bool": (setting(value=True), ("value",), "WRONG_TYPE"),
    "value_array": (setting(value=[1]), ("value",), "WRONG_TYPE"),
    "event_id_bad": (setting(event_id="not-a-uuid"), ("event_id",), "BAD_EVENT_ID"),
    "event_id_newline": (lambda e: {**e, "event_id": e["event_id"] + "\n"}, ("event_id",), "BAD_EVENT_ID"),
    "site_empty": (setting(site_id=""), ("site_id",), "SCHEMA_VALIDATION_ERROR"),
    "device_long": (setting(device_id="d" * 21), ("device_id",), "SCHEMA_VALIDATION_ERROR"),
    "ts_text": (setting(event_ts="yesterday"), ("event_ts",), "BAD_TIMESTAMP"),
    "ts_no_z": (setting(event_ts="2026-10-20T08:00:00"), ("event_ts",), "BAD_TIMESTAMP"),
    "ts_calendar": (setting(event_ts="2026-02-30T08:00:00Z"), ("event_ts",), "BAD_TIMESTAMP"),
    "ts_number": (setting(event_ts=1760947200), ("event_ts",), "BAD_TIMESTAMP"),
    "ts_future": (setting(event_ts=now_text(3600)), ("event_ts",), "FUTURE_TIMESTAMP"),
    "sensor_unknown": (setting(sensor_type="pressure"), ("sensor_type",), "UNKNOWN_SENSOR_TYPE"),
    "sensor_capital": (setting(sensor_type="Humidity"), ("sensor_type",), "UNKNOWN_SENSOR_TYPE"),
    "device_unknown": (setting(device_id="S99T99"), ("device_id",), "UNKNOWN_DEVICE"),
    "site_other": (setting(site_id="S02"), ("site_id",), "SITE_MISMATCH"),
    "sensor_other": (setting(sensor_type="temperature", unit="\u00b0C", value=20.0), ("sensor_type", "unit", "value"), "SENSOR_TYPE_MISMATCH"),
    "unit_wrong": (setting(unit="ppm"), ("unit",), "UNIT_MISMATCH"),
    "value_high": (setting(value=100.5), ("value",), "OUT_OF_RANGE"),
    "value_huge": (lambda e: {**e, "value": 1e999}, ("value",), "OUT_OF_RANGE"),
}

def _single(name, fault):
    mutate, _field, code = fault
    return (name, lambda: mutate(good()), code)


SINGLE = [("valid", good, None)] + [_single(name, fault) for name, fault in FAULTS.items()]


def pair_cases():
    for (a, (fa, field_a, code_a)), (b, (fb, field_b, code_b)) in itertools.combinations(FAULTS.items(), 2):
        if set(field_a) & set(field_b):
            continue  # two faults on the same field are not independent
        yield f"{a}+{b}", (lambda fa=fa, fb=fb: fb(fa(good()))), code_a, code_b


RAW_TEXTS = [
    ("blank", "", "INVALID_JSON"), ("spaces", "   ", "INVALID_JSON"), ("broken", "{not json", "INVALID_JSON"),
    ("nan", '{"value": NaN}', "INVALID_JSON"), ("array", "[1, 2]", "WRONG_TYPE"), ("number", "42", "WRONG_TYPE"),
    ("null", "null", "WRONG_TYPE"), ("empty_object", "{}", "MISSING_FIELD"), ("deep", "[" * 5000, "INVALID_JSON"),
]


def dumps(event):
    text = json.dumps(event, ensure_ascii=False)
    return text.replace("1e+999", "1e999").replace("Infinity", "1e999")


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("parity")
        .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    yield session
    session.stop()


def build_payloads():
    payloads = {}
    for name, make, _ in SINGLE:
        payloads[f"single:{name}"] = dumps(make())
    for name, make, _a, _b in pair_cases():
        payloads[f"pair:{name}"] = dumps(make())
    for name, text, _ in RAW_TEXTS:
        payloads[f"raw:{name}"] = text
    return payloads


PAYLOADS = build_payloads()


@pytest.fixture(scope="module")
def spark_codes(spark):
    names = list(PAYLOADS)
    df = spark.createDataFrame([(PAYLOADS[n],) for n in names], ["v"])
    raw = df.select(
        F.col("v").cast("binary").alias("value"), F.lit("t").alias("topic"), F.lit(0).alias("partition"),
        F.lit(0).cast("long").alias("offset"), F.current_timestamp().alias("timestamp"),
    )
    devices_df, sensors_df = reference_frames(spark, REFERENCE)
    rows = _validated_stream(raw, devices_df, sensors_df).select("raw_payload", "reason_code").collect()
    by_payload = {r["raw_payload"]: r["reason_code"] for r in rows}
    return {n: by_payload[PAYLOADS[n]] for n in names}


def python_code(payload):
    result = process_event_payload(payload, REGISTRY)
    return None if result["valid"] else result["reason_code"]


def test_there_are_enough_cases_to_mean_something():
    assert len(PAYLOADS) > 250


@pytest.mark.parametrize("key", list(PAYLOADS))
def test_python_and_spark_agree(key, spark_codes):
    assert python_code(PAYLOADS[key]) == spark_codes[key], key


@pytest.mark.parametrize("name,make,expected", SINGLE, ids=[c[0] for c in SINGLE])
def test_single_fault_gives_its_own_reason(name, make, expected, spark_codes):
    assert spark_codes[f"single:{name}"] == expected


@pytest.mark.parametrize("name,text,expected", RAW_TEXTS, ids=[c[0] for c in RAW_TEXTS])
def test_unreadable_payloads(name, text, expected, spark_codes):
    assert spark_codes[f"raw:{name}"] == expected


def test_the_first_failing_check_decides_for_every_pair(spark_codes):
    wrong = []
    for name, _make, code_a, code_b in pair_cases():
        expected = min(code_a, code_b, key=ORDER.index)
        if spark_codes[f"pair:{name}"] != expected:
            wrong.append((name, spark_codes[f"pair:{name}"], expected))
    assert not wrong, wrong[:10]
