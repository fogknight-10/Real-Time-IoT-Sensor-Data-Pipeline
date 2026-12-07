"""Check a simulator run against what the pipeline wrote (dead-letter and duplicate KPIs).

    python scripts/reconcile_run.py                 # the newest manifest in data/sim_runs (or SIM_RUN_DIR)
    python scripts/reconcile_run.py path/to/run.json
    python scripts/reconcile_run.py --help

The manifest lists what Kafka confirmed for each kind of damaged event. This script counts what
arrived in the lake during the run and compares:
  * dlq/    one record per rejected event, by reason code        (KPI: 100% of invalid events captured)
  * late/   one row per late event                               (D05)
  * clean+late   distinct event_ids = valid unique events         (KPI: data completeness, duplicate rate 0)
Run it after the pipeline has caught up (a minute after the simulator stops).
"""
import argparse
import json
import os
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import _common  # noqa: F401  (puts the project root on sys.path)

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from src.common.errors import ROOT, ConfigError, run_cli
from src.data_quality.extra_fields import has_extra_field

SLACK = timedelta(seconds=60)


def _table(lake: Path, layer: str):
    folder = lake / layer / "sensor_events"
    if not folder.exists():
        return None
    table = ds.dataset(str(folder), format="parquet", partitioning="hive").to_table()
    return table if table.num_rows else None   # a layer with only _spark_metadata counts as empty


def _bound(value, typ):
    """Match a UTC datetime to the column's timestamp type (unit and time zone).

    Spark writes the lake's timestamps without a time zone (timestamp[ns]), while the manifest times are UTC.
    pyarrow cannot compare the two types, so the bound is converted to the column's own type (found in the first real run)."""
    if typ.tz is None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return pa.scalar(value, type=pa.timestamp(typ.unit, tz=typ.tz))


def _window(table, column, start, end):
    if table is None or table.num_rows == 0:
        return table
    stamp = table[column]
    return table.filter(pc.and_(pc.greater_equal(stamp, _bound(start, stamp.type)),
                                pc.less_equal(stamp, _bound(end, stamp.type))))


def reconcile(manifest: dict, lake: Path) -> list:
    """Return (name, expected, actual, ok) rows."""
    started = datetime.fromisoformat(manifest["started_at"].replace("Z", "+00:00")) - SLACK
    ended = datetime.fromisoformat(manifest["ended_at"].replace("Z", "+00:00")) + SLACK
    expected = manifest["expected_after_pipeline"]
    rows = []

    dlq = _window(_table(lake, "dlq"), "received_ts", started, ended)
    actual = Counter(dlq["reason_code"].to_pylist()) if dlq is not None else Counter()
    codes = sorted(set(expected["dlq_by_reason_code"]) | set(actual))
    for code in codes:
        want, got = expected["dlq_by_reason_code"].get(code, 0), actual.get(code, 0)
        rows.append((f"DLQ {code}", want, got, want == got))
    rows.append(("DLQ total", expected["dlq_total"], sum(actual.values()), expected["dlq_total"] == sum(actual.values())))

    late = _window(_table(lake, "late"), "ingest_ts", started, ended)
    got_late = late.num_rows if late is not None else 0
    rows.append(("late events", expected["late_events"], got_late, expected["late_events"] == got_late))

    ids = set()
    for layer in ("clean", "late"):
        part = _window(_table(lake, layer), "ingest_ts", started, ended)
        if part is not None:
            ids |= set(part["event_id"].to_pylist())
    rows.append(("valid unique events (clean + late)", expected["valid_unique_events"], len(ids),
                 expected["valid_unique_events"] == len(ids)))
    clean = _window(_table(lake, "clean"), "ingest_ts", started, ended)
    if clean is not None and clean.num_rows:
        dupes = clean.num_rows - len(set(clean["event_id"].to_pylist()))
        rows.append(("duplicate event_ids in clean", 0, dupes, dupes == 0))
    raw = _window(_table(lake, "raw"), "ingest_ts", started, ended)
    want = expected.get("extra_fields_dropped", 0)
    got = sum(1 for payload in raw["raw_payload"].to_pylist() if has_extra_field(payload)) if raw is not None else 0
    rows.append(("extra fields dropped", want, got, want == got))
    return rows


def main():
    folder = Path(os.getenv("SIM_RUN_DIR") or ROOT / "data" / "sim_runs")
    lake = Path(os.getenv("LAKE_ROOT") or ROOT / "data" / "lake")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("manifest", nargs="?", help="run manifest written by the simulator (default: the newest one)")
    args = parser.parse_args()
    if args.manifest:
        path = Path(args.manifest)
    else:
        found = sorted(folder.glob("*.json"))
        if not found:
            raise ConfigError("E-CFG-002", f"No simulator run manifest found in {folder}.",
                              "Run the simulator first; it writes one manifest per run.")
        path = found[-1]
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ConfigError("E-CFG-002", f"The manifest was not found: {path}", "Check the path.") from None
    except ValueError:
        raise ConfigError("E-CFG-003", f"The manifest is not valid JSON: {path}", "Use a file written by the simulator.") from None

    rows = reconcile(manifest, lake)
    print(f"Run {manifest['run_id']}  ({manifest['events_queued']} queued, {manifest['events_not_delivered']} not delivered)")
    width = max(len(r[0]) for r in rows)
    for name, want, got, ok in rows:
        print(f"  {'OK  ' if ok else 'FAIL'} {name:<{width}}  expected {want:>6}  found {got:>6}")
    failed = [r for r in rows if not r[3]]
    print("All checks passed." if not failed else f"{len(failed)} check(s) failed. If the job is still catching up, wait a minute and run again.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(run_cli(main, "reconciliation"))
