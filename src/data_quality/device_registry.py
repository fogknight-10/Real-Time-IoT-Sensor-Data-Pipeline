"""Runtime validation for device registration, device-to-site and device-to-sensor matching."""

from collections.abc import Mapping
from typing import Any


def _site_of(entry: Any) -> str:
    return entry if isinstance(entry, str) else entry.site_id


def validate_device_registration(
    event: Mapping[str, Any],
    registry: Mapping[str, Any],
) -> dict[str, Any]:
    """Check device existence, its registered site and its registered sensor type.

    registry maps device_id to either its site_id (a string) or a Device that also
    carries sensor_type. A string entry skips the sensor type check. An empty or
    incomplete registry is not filled with assumed devices.
    """
    device_id = event.get("device_id")
    site_id = event.get("site_id")

    if device_id not in registry:
        return {
            "valid": False,
            "reason_code": "UNKNOWN_DEVICE",
            "errors": [f"device_id {device_id!r} is not registered"],
        }

    entry = registry[device_id]
    registered_site = _site_of(entry)
    if site_id != registered_site:
        return {
            "valid": False,
            "reason_code": "SITE_MISMATCH",
            "errors": [
                f"device_id {device_id!r} is registered to site "
                f"{registered_site!r}, not {site_id!r}"
            ],
        }

    registered_type = getattr(entry, "sensor_type", None)
    if registered_type is not None and event.get("sensor_type") != registered_type:
        return {
            "valid": False,
            "reason_code": "SENSOR_TYPE_MISMATCH",
            "errors": [
                f"device_id {device_id!r} is registered as {registered_type!r}, "
                f"not {event.get('sensor_type')!r}"
            ],
        }

    return {"valid": True, "reason_code": None, "errors": []}
