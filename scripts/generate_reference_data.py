"""Generate the fixed reference data: data/reference/{sites,sensor_types,devices}.csv.

Rules (System Analysis section 4.1, the Requirements event data table, and the team's review of
the decision workbook):
  * 5 sites, S01 to S05, 100 devices each; 500 devices.
  * The 100 devices of a site are split equally over the four sensor types: 25 each.
  * A device name says where it is and what it measures: S01T01 is site S01, Temperature sensor 01.
    Type letters: T temperature, H humidity, C co2, P power (column "code" in sensor_types.csv).

The files are written as UTF-8 without BOM, LF line endings. Run it once; the
output is committed and is the single source of truth for the simulator, the
validators, the streaming job, the contract schema and the SQL Server seed load.
"""
import csv
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "reference"

SITES = 5
DEVICES_PER_SITE = 100
SENSOR_TYPES = [
    # sensor_type, code, unit, min_value, max_value
    ("temperature", "T", "\u00b0C", -40, 85),
    ("humidity", "H", "%", 0, 100),
    ("co2", "C", "ppm", 0, 5000),
    ("power", "P", "W", 0, 5000),
]
REGISTERED_AT = "2026-10-19T00:00:00Z"


def write(name, header, rows):
    path = OUT / name
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
    print(f"wrote {path.relative_to(ROOT)} ({len(rows)} rows)")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    write("sensor_types.csv", ["sensor_type", "code", "unit", "min_value", "max_value"], SENSOR_TYPES)
    write(
        "sites.csv",
        ["site_id", "site_name", "region"],
        [(f"S{n:02d}", f"Site {n:02d}", "Demo") for n in range(1, SITES + 1)],
    )
    per_type = DEVICES_PER_SITE // len(SENSOR_TYPES)
    assert per_type * len(SENSOR_TYPES) == DEVICES_PER_SITE, "devices per site must split equally over the sensor types"
    devices = []
    for site in range(1, SITES + 1):
        for sensor, code, _unit, _low, _high in SENSOR_TYPES:
            for number in range(1, per_type + 1):
                devices.append((f"S{site:02d}{code}{number:02d}", f"S{site:02d}", sensor, "active", REGISTERED_AT))
    write("devices.csv", ["device_id", "site_id", "sensor_type", "status", "registered_at"], devices)

    # The contract schema is generated from the same data so the two cannot drift.
    from src.common.reference import build_contract_schema, load_reference

    schema = build_contract_schema(load_reference(OUT))
    target = ROOT / "src" / "contracts" / "sensor_event.schema.json"
    target.write_text(json.dumps(schema, indent=2, ensure_ascii=True) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote {target.relative_to(ROOT)}")


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    main()
