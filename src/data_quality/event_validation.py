"""Per-event validation. One ordered list of checks; the first failure decides the reason code.

The Spark job (src/streaming/pipeline.py) applies the same checks in the same
order, and tests/unit/test_validator_parity.py proves the two agree. Units and
ranges come from data/reference/sensor_types.csv, never from literals in code.

Order of checks (baseline section 9):
   1 payload is a JSON object          WRONG_TYPE        (bad JSON text is INVALID_JSON, found by the caller)
   2 every required field present      MISSING_FIELD
   3 no required field is null         NULL_VALUE
   4 types, formats, lengths           WRONG_TYPE / BAD_EVENT_ID / SCHEMA_VALIDATION_ERROR
   5 event_ts is ISO 8601 UTC with Z   BAD_TIMESTAMP
   6 event_ts not > 5 s in the future  FUTURE_TIMESTAMP
   7 sensor_type is in the dictionary  UNKNOWN_SENSOR_TYPE
   8 device is registered              UNKNOWN_DEVICE        (only when a registry is given)
   9 site matches the device           SITE_MISMATCH         (only when a registry is given)
  10 sensor type matches the device    SENSOR_TYPE_MISMATCH  (only when a registry is given)
  11 unit matches the sensor type      UNIT_MISMATCH
  12 value inside the range            OUT_OF_RANGE          (NaN and infinity fail here)
"""

import re
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from src.common.errors import REASON_MESSAGES
from src.common.reference import default_reference

REQUIRED_FIELDS = ("event_id", "device_id", "site_id", "sensor_type", "value", "unit", "event_ts")
STRING_FIELDS = ("event_id", "device_id", "site_id", "sensor_type", "unit")
MAX_LENGTH = {"device_id": 20, "site_id": 20, "sensor_type": 20, "unit": 10}

UUID_PATTERN = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z")
TIMESTAMP_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z\Z")


def _reject(code: str, errors: list[str]) -> dict[str, Any]:
    return {
        "valid": False,
        "reason_code": code,
        "message": REASON_MESSAGES[code],
        "errors": errors,
        "event": None,
    }


def _calendar_timestamp_is_valid(value: Any) -> bool:
    if not isinstance(value, str) or not TIMESTAMP_PATTERN.match(value):
        return False
    try:
        datetime.fromisoformat(value[:-1] + "+00:00")
        return True
    except ValueError:
        return False


def validate_event(
    event: Any,
    registry: Mapping[str, Any] | None = None,
    *,
    sensor_types: Mapping[str, Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Validate one parsed event. registry maps device_id to a Device (or to a site_id string).

    Every rejection carries reason_code (for machines) and message (for people).
    Duplicate suppression and lateness are decided later, in the streaming job.
    """
    if not isinstance(event, dict):
        return _reject("WRONG_TYPE", ["event must be a JSON object"])

    missing = [f for f in REQUIRED_FIELDS if f not in event]
    if missing:
        return _reject("MISSING_FIELD", [f"{f}: required field is missing" for f in missing])

    nulls = [f for f in REQUIRED_FIELDS if event[f] is None]
    if nulls:
        return _reject("NULL_VALUE", [f"{f}: must not be null" for f in nulls])

    for field in STRING_FIELDS:
        if not isinstance(event[field], str):
            return _reject("WRONG_TYPE", [f"{field}: must be a string"])
    value = event["value"]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return _reject("WRONG_TYPE", ["value: must be a number"])
    if not UUID_PATTERN.match(event["event_id"]):
        return _reject("BAD_EVENT_ID", ["event_id: must be a UUID"])
    for field, limit in MAX_LENGTH.items():
        if not 1 <= len(event[field]) <= limit:
            return _reject("SCHEMA_VALIDATION_ERROR", [f"{field}: must be 1 to {limit} characters"])

    if not _calendar_timestamp_is_valid(event["event_ts"]):
        return _reject("BAD_TIMESTAMP", ["event_ts: not an ISO 8601 UTC timestamp with Z"])

    from src.data_quality.future_timestamp import validate_future_timestamp

    future_check = validate_future_timestamp(event["event_ts"], now=now)
    if not future_check["valid"]:
        return _reject(future_check["reason_code"], future_check["errors"])

    types = sensor_types if sensor_types is not None else default_reference().sensor_types
    sensor = types.get(event["sensor_type"])
    if sensor is None:
        return _reject("UNKNOWN_SENSOR_TYPE", [f"sensor_type {event['sensor_type']!r} is not in the dictionary"])

    if registry is not None:
        from src.data_quality.device_registry import validate_device_registration

        registration = validate_device_registration(event, registry)
        if not registration["valid"]:
            return _reject(registration["reason_code"], registration["errors"])

    if event["unit"] != sensor.unit:
        return _reject("UNIT_MISMATCH", [f"unit: {event['unit']!r} does not match {sensor.unit!r}"])

    if not sensor.min_value <= value <= sensor.max_value:  # False for NaN too
        return _reject("OUT_OF_RANGE", [f"value: {value!r} is outside {sensor.min_value:g} to {sensor.max_value:g}"])

    normalized = {key: event[key] for key in REQUIRED_FIELDS}
    return {
        "valid": True,
        "reason_code": None,
        "message": None,
        "errors": [],
        "event": normalized,
        "extra_fields_dropped": len(event) > len(normalized),
    }
