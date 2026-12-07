"""Record-level adapter for validating incoming Kafka event payloads."""

import json
import logging
from typing import Any

from src.common.errors import REASON_MESSAGES
from src.data_quality.event_validation import validate_event

log = logging.getLogger(__name__)


def _reject_constant(name: str):
    # Python accepts NaN / Infinity, but they are not JSON and would corrupt averages.
    raise ValueError(f"{name} is not valid JSON")


def _rejection(code: str, payload: Any, errors: list[str]) -> dict:
    return {
        "valid": False,
        "reason_code": code,
        "reason": code,  # kept for older callers; new code should read reason_code
        "message": REASON_MESSAGES[code],
        "errors": errors,
        "event": None,
        "raw_payload": payload,
    }


def process_event_payload(
    payload: str,
    registry: Any = None,
    *,
    now: Any = None,
) -> dict:
    """Parse and validate one JSON payload, preserving its original contents.

    One bad record must never stop a job: every failure becomes a rejection with
    a reason code and a plain message, so the caller can send it to the DLQ.
    """
    try:
        event = json.loads(payload, parse_constant=_reject_constant)
    except (ValueError, TypeError, RecursionError):
        # ValueError covers JSONDecodeError and invalid UTF-8; RecursionError covers
        # absurdly deep nesting.
        return _rejection("INVALID_JSON", payload, ["payload is not valid JSON"])

    try:
        result = validate_event(event, registry=registry, now=now)
    except Exception:  # noqa: BLE001 - a poison record must not stop the stream
        log.exception("Unexpected error while validating one event; sending it to the DLQ")
        return _rejection("PROCESSING_ERROR", payload, ["internal error while validating the event"])

    result = {**result, "raw_payload": payload}
    result.setdefault("reason", result["reason_code"])
    return result
