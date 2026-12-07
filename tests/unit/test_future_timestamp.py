from datetime import datetime, timedelta, timezone

from src.data_quality.future_timestamp import validate_future_timestamp


NOW = datetime(2026, 10, 24, 12, 0, 0, tzinfo=timezone.utc)


def ts(value):
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def test_timestamp_within_tolerance_is_valid():
    result = validate_future_timestamp(ts(NOW + timedelta(seconds=5)), now=NOW)
    assert result["valid"] is True


def test_timestamp_more_than_five_seconds_ahead_is_rejected():
    result = validate_future_timestamp(ts(NOW + timedelta(seconds=6)), now=NOW)
    assert result["valid"] is False
    assert result["reason_code"] == "FUTURE_TIMESTAMP"


def test_past_timestamp_is_valid_for_future_check():
    result = validate_future_timestamp(ts(NOW - timedelta(minutes=1)), now=NOW)
    assert result["valid"] is True


def test_malformed_timestamp_is_rejected():
    result = validate_future_timestamp("not-a-timestamp", now=NOW)
    assert result["valid"] is False
    assert result["reason_code"] == "BAD_TIMESTAMP"


def test_naive_now_is_rejected():
    try:
        validate_future_timestamp(ts(NOW), now=datetime(2026, 10, 24, 12, 0, 0))
    except ValueError as exc:
        assert "timezone-aware" in str(exc)
    else:
        raise AssertionError("Expected naive now to be rejected")
