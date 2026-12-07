import json
from datetime import datetime, timezone

from src.streaming.event_processing import process_event_payload


def test_malformed_json_returns_dead_letter_result():
    payload = '{"event_id":'
    result = process_event_payload(payload)

    assert result["valid"] is False
    assert result["reason"] == "INVALID_JSON"
    assert result["event"] is None
    assert result["raw_payload"] == payload


def test_schema_invalid_event_preserves_original_payload():
    payload = json.dumps({"unexpected": "field"})
    result = process_event_payload(payload)

    assert result["valid"] is False
    assert result["raw_payload"] == payload
    assert result["event"] is None


def test_valid_json_preserves_original_payload():
    payload = json.dumps({
        "event_id": "550e8400-e29b-41d4-a716-446655440000",
        "device_id": "device-001",
        "site_id": "S01",
        "sensor_type": "temperature",
        "value": 22.5,
        "unit": "°C",
        "event_ts": "2025-01-01T12:00:00Z",
    })
    fixed_now = datetime(2025, 1, 1, 12, 0, tzinfo=timezone.utc)

    result = process_event_payload(payload, now=fixed_now)

    assert result["valid"] is True
    assert result["raw_payload"] == payload
    assert result["event"]["event_id"] == "550e8400-e29b-41d4-a716-446655440000"

