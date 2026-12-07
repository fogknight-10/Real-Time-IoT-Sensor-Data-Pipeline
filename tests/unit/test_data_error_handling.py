"""Unexpected input must become a reasoned rejection, never a crash or a wrong 'valid'."""
import json
import uuid
from datetime import datetime, timezone

import pytest

from src.data_quality.event_validation import validate_event
from src.streaming import event_processing
from src.streaming.event_processing import process_event_payload

REGISTRY = {"DEV-1": "SITE-1"}
NOW = datetime(2026, 10, 25, 12, 0, 0, tzinfo=timezone.utc)


def event(**changes):
    base = {
        "event_id": str(uuid.uuid4()), "device_id": "DEV-1", "site_id": "SITE-1",
        "sensor_type": "humidity", "value": 45.0, "unit": "%", "event_ts": "2026-10-25T12:00:00.000Z",
    }
    base.update(changes)
    return base


def run(payload):
    return process_event_payload(payload, REGISTRY, now=NOW)


def test_a_normal_event_is_accepted():
    assert run(json.dumps(event()))["valid"] is True


@pytest.mark.parametrize("payload", [
    '{"value": NaN}', '{"value": Infinity}', '{"value": -Infinity}',
    "[" * 100_000,                 # absurd nesting
    b"\xff\xfe\x00bad",            # not UTF-8
    "", "   ", "{not json", None,
])
def test_unreadable_payloads_are_invalid_json_not_crashes(payload):
    result = run(payload)
    assert result["valid"] is False and result["reason_code"] == "INVALID_JSON"


def test_nan_is_not_accepted_even_when_passed_as_a_python_object():
    result = validate_event(event(value=float("nan")), REGISTRY, now=NOW)
    assert result["valid"] is False and result["reason_code"] == "OUT_OF_RANGE"


@pytest.mark.parametrize("changes,expected", [
    ({"device_id": 123}, "WRONG_TYPE"),
    ({"site_id": 5}, "WRONG_TYPE"),
    ({"device_id": ""}, "SCHEMA_VALIDATION_ERROR"),
    ({"device_id": "D" * 65}, "SCHEMA_VALIDATION_ERROR"),
    ({"event_id": str(uuid.uuid4()) + "\n"}, "BAD_EVENT_ID"),     # '$' used to accept a trailing newline
    ({"event_id": 5}, "WRONG_TYPE"),
    ({"event_ts": "2026-10-25T12:00:00.000Z\n"}, "BAD_TIMESTAMP"),
    ({"value": True}, "WRONG_TYPE"),
    ({"value": {"a": 1}}, "WRONG_TYPE"),
])
def test_field_problems_get_an_honest_reason_not_bad_timestamp(changes, expected):
    result = run(json.dumps(event(**changes)))
    assert result["reason_code"] == expected


def test_every_rejection_has_a_code_a_plain_message_and_the_original_payload():
    for payload in ('{"x":1}', "{bad", "42", json.dumps(event(unit="W"))):
        result = run(payload)
        assert result["valid"] is False
        assert result["reason_code"] and result["message"] and result["raw_payload"] == payload
        assert result["reason"] == result["reason_code"]       # old key still works


def test_one_poison_record_does_not_stop_the_stream(monkeypatch, caplog):
    def explode(*args, **kwargs):
        raise RuntimeError("bug in a validator")
    monkeypatch.setattr(event_processing, "validate_event", explode)
    result = run(json.dumps(event()))
    assert result["valid"] is False and result["reason_code"] == "PROCESSING_ERROR"
    assert "bug in a validator" in caplog.text           # the cause is logged for the team
