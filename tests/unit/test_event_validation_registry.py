from datetime import datetime, timedelta, timezone

from src.data_quality.event_validation import validate_event


REGISTRY = {
    "S01T01": "S01",
}

NOW = datetime(2026, 10, 24, 12, 0, 0, tzinfo=timezone.utc)


def valid_event():
    return {
        "event_id": "123e4567-e89b-12d3-a456-426614174000",
        "device_id": "S01T01",
        "site_id": "S01",
        "sensor_type": "temperature",
        "value": 22.5,
        "unit": "°C",
        "event_ts": "2026-10-24T12:00:00Z",
    }


def test_registered_device_with_matching_site_is_valid():
    result = validate_event(valid_event(), registry=REGISTRY, now=NOW)

    assert result["valid"] is True


def test_unknown_device_is_rejected_by_event_validator():
    event = valid_event()
    event["device_id"] = "S99T99"

    result = validate_event(event, registry=REGISTRY, now=NOW)

    assert result["valid"] is False
    assert result["reason_code"] == "UNKNOWN_DEVICE"
    assert result["event"] is None


def test_site_mismatch_is_rejected_by_event_validator():
    event = valid_event()
    event["site_id"] = "S02"

    result = validate_event(event, registry=REGISTRY, now=NOW)

    assert result["valid"] is False
    assert result["reason_code"] == "SITE_MISMATCH"
    assert result["event"] is None


def test_registry_is_optional():
    result = validate_event(valid_event(), now=NOW)

    assert result["valid"] is True


def test_event_six_seconds_in_future_is_rejected():
    event = valid_event()
    event["event_ts"] = (NOW + timedelta(seconds=6)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    result = validate_event(event, registry=REGISTRY, now=NOW)

    assert result["valid"] is False
    assert result["reason_code"] == "FUTURE_TIMESTAMP"


def test_event_exactly_five_seconds_in_future_is_accepted():
    event = valid_event()
    event["event_ts"] = (NOW + timedelta(seconds=5)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    result = validate_event(event, registry=REGISTRY, now=NOW)

    assert result["valid"] is True
