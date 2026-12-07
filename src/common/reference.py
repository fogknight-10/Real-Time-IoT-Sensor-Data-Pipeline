"""Reference data: the one place where sensor types, sites and devices are defined.

Files (data/reference/): sensor_types.csv, sites.csv, devices.csv. They are the
same seed files the Airflow reference load puts into the dimension tables. The
simulator, both validators, the streaming job and the contract schema all read
them, so a unit, a range or a device cannot differ between modules.
"""

from __future__ import annotations

import csv
import math
import os
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from src.common.errors import ROOT, ConfigError

SITE_ID_PATTERN = re.compile(r"^S\d{2}$")
DEVICE_ID_PATTERN = re.compile(r"^S\d{2}[A-Z]\d{2}$")
SENSOR_CODE_PATTERN = re.compile(r"^[A-Z]$")
SENSOR_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
STATUSES = ("active", "retired")

SENSOR_COLUMNS = ["sensor_type", "code", "unit", "min_value", "max_value"]
SITE_COLUMNS = ["site_id", "site_name", "region"]
DEVICE_COLUMNS = ["device_id", "site_id", "sensor_type", "status", "registered_at"]

_FIX_HINT = "Restore the file from the repository, or run: python scripts/generate_reference_data.py"


@dataclass(frozen=True)
class SensorType:
    name: str
    code: str   # one letter used in device names: S01T01 is site S01, Temperature sensor 01
    unit: str
    min_value: float
    max_value: float


@dataclass(frozen=True)
class Device:
    device_id: str
    site_id: str
    sensor_type: str
    status: str = "active"


@dataclass(frozen=True)
class Reference:
    sensor_types: dict
    sites: dict
    devices: dict

    def active_devices(self) -> dict:
        """device_id -> Device for every device that may send events."""
        return {k: d for k, d in self.devices.items() if d.status == "active"}


def reference_dir() -> Path:
    return Path(os.getenv("REFERENCE_DIR") or ROOT / "data" / "reference")


def _read_rows(path: Path, columns: list):
    try:
        with path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader, None)
            rows = [(n, row) for n, row in enumerate(reader, start=2) if row]
    except FileNotFoundError:
        raise ConfigError("E-CFG-002", f"The reference data file was not found: {path}", _FIX_HINT) from None
    except UnicodeDecodeError:
        raise ConfigError("E-CFG-003", f"The reference data file is not saved as UTF-8: {path}",
                          "Save the file as UTF-8 without BOM.") from None
    except OSError as exc:
        raise ConfigError("E-CFG-002", f"The reference data file cannot be read ({exc.strerror}): {path}", _FIX_HINT) from None
    if header is None or [h.strip() for h in header] != columns:
        raise ConfigError("E-CFG-003", f"{path.name} must start with the header: {','.join(columns)}", _FIX_HINT)
    for number, row in rows:
        if len(row) != len(columns):
            raise ConfigError("E-CFG-003", f"{path.name} line {number}: expected {len(columns)} values, found {len(row)}.", _FIX_HINT)
    return rows


def _bad(path: Path, number: int, problem: str) -> ConfigError:
    return ConfigError("E-CFG-003", f"{path.name} line {number}: {problem}", _FIX_HINT)


def load_reference(directory=None) -> Reference:
    """Read and cross-check the three reference files; raise ConfigError with the line number if wrong."""
    base = Path(directory) if directory else reference_dir()

    sensor_types = {}
    path = base / "sensor_types.csv"
    for number, (name, code, unit, low, high) in _read_rows(path, SENSOR_COLUMNS):
        if not SENSOR_NAME_PATTERN.match(name) or name in sensor_types:
            raise _bad(path, number, f"sensor_type {name!r} is not a unique lower-case name.")
        if not SENSOR_CODE_PATTERN.match(code) or any(t.code == code for t in sensor_types.values()):
            raise _bad(path, number, f"code {code!r} must be a unique capital letter.")
        if not unit or len(unit) > 10:
            raise _bad(path, number, "unit must be 1 to 10 characters.")
        try:
            low_v, high_v = float(low), float(high)
        except ValueError:
            raise _bad(path, number, "min_value and max_value must be numbers.") from None
        if not (math.isfinite(low_v) and math.isfinite(high_v) and low_v < high_v):
            raise _bad(path, number, "min_value must be lower than max_value.")
        sensor_types[name] = SensorType(name, code, unit, low_v, high_v)
    if not sensor_types:
        raise ConfigError("E-CFG-003", f"{path.name} has no sensor types.", _FIX_HINT)

    sites = {}
    path = base / "sites.csv"
    for number, (site_id, site_name, region) in _read_rows(path, SITE_COLUMNS):
        if not SITE_ID_PATTERN.match(site_id) or site_id in sites:
            raise _bad(path, number, f"site_id {site_id!r} must be unique and look like S01.")
        sites[site_id] = {"site_name": site_name, "region": region}
    if not sites:
        raise ConfigError("E-CFG-003", f"{path.name} has no sites.", _FIX_HINT)

    devices = {}
    path = base / "devices.csv"
    for number, (device_id, site_id, sensor, status, _registered_at) in _read_rows(path, DEVICE_COLUMNS):
        if not DEVICE_ID_PATTERN.match(device_id) or device_id in devices:
            raise _bad(path, number, f"device_id {device_id!r} must be unique and look like S01T01.")
        if site_id not in sites:
            raise _bad(path, number, f"site_id {site_id!r} is not in sites.csv.")
        if sensor not in sensor_types:
            raise _bad(path, number, f"sensor_type {sensor!r} is not in sensor_types.csv.")
        if not device_id.startswith(site_id + sensor_types[sensor].code):
            raise _bad(path, number, f"device_id {device_id!r} must start with its site and sensor code "
                                     f"({site_id}{sensor_types[sensor].code}).")
        if status not in STATUSES:
            raise _bad(path, number, f"status must be one of {', '.join(STATUSES)}.")
        devices[device_id] = Device(device_id, site_id, sensor, status)
    if not any(d.status == "active" for d in devices.values()):
        raise ConfigError("E-CFG-003", f"{path.name} has no active devices.", _FIX_HINT)
    return Reference(sensor_types, sites, devices)


@lru_cache(maxsize=4)
def _cached(directory: str) -> Reference:
    return load_reference(directory)


def default_reference() -> Reference:
    """The reference data from the configured folder, read once per process."""
    return _cached(str(reference_dir()))


# ------------------------------------------------------- contract schema

def build_contract_schema(reference: Reference) -> dict:
    """The JSON Schema for one sensor event, generated from the reference data."""
    names = list(reference.sensor_types)
    all_of = []
    for name, sensor in reference.sensor_types.items():
        all_of.append({
            "if": {"required": ["sensor_type"], "properties": {"sensor_type": {"const": name}}},
            "then": {"properties": {
                "unit": {"const": sensor.unit},
                "value": {"minimum": _num(sensor.min_value), "maximum": _num(sensor.max_value)},
            }},
        })
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "sensor_event.schema.json",
        "title": "SensorEvent",
        "description": (
            "Contract for one sensor reading published by a device (or the simulator) to the raw Kafka "
            "topic. UTF-8 JSON. Generated by scripts/generate_reference_data.py from data/reference; do "
            "not edit by hand. Decisions D06 to D11 of the project decision log."
        ),
        "type": "object",
        "required": ["event_id", "device_id", "site_id", "sensor_type", "value", "unit", "event_ts"],
        "properties": {
            "event_id": {
                "description": "UUID created by the producer, globally unique; reused when a send is retried (D06).",
                "type": "string", "minLength": 36, "maxLength": 36,
                "pattern": "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
            },
            "device_id": {"description": "Must exist in the device registry (runtime check).",
                          "type": "string", "minLength": 1, "maxLength": 20},
            "site_id": {"description": "Must match the site registered for device_id (runtime check, D07).",
                        "type": "string", "minLength": 1, "maxLength": 20},
            "sensor_type": {"description": "Kind of reading; must also be the sensor type registered for the device.",
                            "enum": names},
            "value": {"description": "Reading value; required, never null; the range depends on sensor_type (D09).",
                      "type": "number"},
            "unit": {"description": "Unit of the reading; must match sensor_type.",
                     "enum": [s.unit for s in reference.sensor_types.values()]},
            "event_ts": {
                "description": "ISO 8601 in UTC with a trailing Z, up to 6 fractional digits (D08). More than 5 s in the future is rejected at runtime.",
                "type": "string", "maxLength": 27,
                "pattern": "^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,6})?Z$",
            },
        },
        "additionalProperties": True,
        "allOf": all_of,
    }


def _num(value: float):
    return int(value) if float(value).is_integer() else value
