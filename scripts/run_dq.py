"""Data quality checks with Great Expectations on the stored layers, plus checks on the SQL tables.

    python scripts/run_dq.py                 # today (UTC)
    python scripts/run_dq.py --day 2026-12-04 --no-sql

Results go to ops.dq_result. Exit code 1 if any suite failed, so a scheduler shows the failure.
"""
import argparse
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import _common  # noqa: F401

import pandas as pd

from src.common.errors import ROOT, ConfigError, run_cli
from src.common.reference import load_reference
from src.data_quality.lake_checks import check_layer, check_sql, write_results
from src.serving.db import connect


def read_partition(lake: Path, layer: str, key: str, day: date) -> pd.DataFrame:
    folder = lake / layer / "sensor_events" / f"{key}={day.isoformat()}"
    return pd.read_parquet(folder) if folder.is_dir() else pd.DataFrame()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--day", default=datetime.now(timezone.utc).date().isoformat())
    parser.add_argument("--no-sql", action="store_true", help="check the lake only")
    args = parser.parse_args()
    try:
        day = date.fromisoformat(args.day)
    except ValueError:
        raise ConfigError("E-CFG-001", f"{args.day!r} is not a date.", "Use the form 2026-12-04.") from None
    lake = Path(os.getenv("LAKE_ROOT") or ROOT / "data" / "lake")
    reference = load_reference()

    results = [
        check_layer(read_partition(lake, "clean", "event_date", day), reference, f"clean {day}", unique_ids=True),
        check_layer(read_partition(lake, "late", "event_date", day), reference, f"late {day}", unique_ids=False),
    ]
    conn = None
    if not args.no_sql:
        conn = connect(autocommit=True)
        results.append(check_sql(conn))
    for r in results:
        note = f"  ({r['note']})" if r.get("note") else ""
        print(f"  {'PASS' if r['success'] else 'FAIL'} {r['suite_name']:<12} {r['target']:<18} "
              f"{r['failed_expectations']} of {r['evaluated_expectations']} checks failed{note}")
    if conn is not None:
        try:
            write_results(conn, results)
        finally:
            conn.close()
    return 0 if all(r["success"] for r in results) else 1


if __name__ == "__main__":
    sys.exit(run_cli(main, "data quality"))
