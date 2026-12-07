"""Daily pipeline counters into ops.pipeline_metric (raw rows, valid rows, late, dead letters, duplicates dropped,
extra fields dropped). Run after the pipeline has caught up.

    python scripts/compute_metrics.py                 # yesterday (UTC)
    python scripts/compute_metrics.py --day 2026-12-04
"""
import argparse
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import _common  # noqa: F401

from src.common.errors import ROOT, ConfigError, run_cli
from src.serving.db import connect


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--day", default=(datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat())
    parser.add_argument("--no-sql", action="store_true", help="print only, do not write to SQL Server")
    args = parser.parse_args()
    from datetime import date
    try:
        day = date.fromisoformat(args.day)
    except ValueError:
        raise ConfigError("E-CFG-001", f"{args.day!r} is not a date.", "Use the form 2026-12-04.") from None
    lake = Path(os.getenv("LAKE_ROOT") or ROOT / "data" / "lake")

    from pyspark.sql import SparkSession
    from src.streaming.spark_settings import configure
    from src.batch.metrics import compute_metrics, write_metrics

    spark = configure(SparkSession.builder.master("local[2]").appName("pipeline-metrics").config("spark.sql.session.timeZone", "UTC")).getOrCreate()
    try:
        metrics = compute_metrics(spark, lake, day)
    finally:
        spark.stop()
    for name, value in metrics.items():
        print(f"  {name:<22} {value:>10}")
    if not args.no_sql:
        conn = connect(autocommit=True)
        try:
            write_metrics(conn, metrics, day)
        finally:
            conn.close()
        print("Written to ops.pipeline_metric.")


if __name__ == "__main__":
    sys.exit(run_cli(main, "pipeline metrics"))
