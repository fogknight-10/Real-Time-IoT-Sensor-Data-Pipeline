"""Runtime policy for rejecting timestamps too far in the future."""

from datetime import datetime, timedelta, timezone
from typing import Any


FUTURE_TIMESTAMP_TOLERANCE = timedelta(seconds=5)


def validate_future_timestamp(
    event_ts: str,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Reject timestamps more than five seconds ahead of UTC now.

    `now` is injectable for deterministic tests. Naive datetimes are rejected
    because this policy requires an explicit UTC-aware reference time.
    """
    if now is None:
        now = datetime.now(timezone.utc)
    elif now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")

    if not isinstance(event_ts, str) or not event_ts.endswith("Z"):
        return {
            "valid": False,
            "reason_code": "BAD_TIMESTAMP",
            "errors": ["event_ts must be an ISO 8601 UTC timestamp ending in Z"],
        }

    try:
        event_time = datetime.fromisoformat(event_ts[:-1] + "+00:00")
    except ValueError:
        return {
            "valid": False,
            "reason_code": "BAD_TIMESTAMP",
            "errors": ["event_ts is not a valid calendar timestamp"],
        }

    if event_time > now.astimezone(timezone.utc) + FUTURE_TIMESTAMP_TOLERANCE:
        return {
            "valid": False,
            "reason_code": "FUTURE_TIMESTAMP",
            "errors": ["event_ts is more than 5 seconds in the future"],
        }

    return {"valid": True, "reason_code": None, "errors": []}
