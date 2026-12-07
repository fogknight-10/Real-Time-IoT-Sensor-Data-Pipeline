"""Bring SQL Server in line with the lake (the gold_backfill job).

    python scripts/gold_backfill.py                       # yesterday and today (UTC)
    python scripts/gold_backfill.py --from 2026-12-04 --to 2026-12-04

Replays the valid events of the clean and late layers through the same idempotent writer the streaming job
uses: events SQL Server already has are skipped, missing ones (for example after a SQL outage, or late
events) are inserted and added to the 1-minute aggregates. Then it compares counts and sums.
Exit code 1 if the lake and SQL Server still differ.
"""
import argparse
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import _common  # noqa: F401

from src.common.errors import ROOT, ConfigError, run_cli
from src.serving.db import connect
from src.serving.writer import ServingWriter


def parse_day(text):
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise ConfigError("E-CFG-001", f"{text!r} is not a date.", "Use the form 2026-12-04.") from None


def main():
    today = datetime.now(timezone.utc).date()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--from", dest="start", default=(today - timedelta(days=1)).isoformat())
    parser.add_argument("--to", dest="end", default=today.isoformat())
    args = parser.parse_args()
    start, end = parse_day(args.start), parse_day(args.end)
    if end < start:
        raise ConfigError("E-CFG-001", "--to is before --from.", "Swap the two dates.")
    lake = Path(os.getenv("LAKE_ROOT") or ROOT / "data" / "lake")

    from pyspark.sql import SparkSession
    from src.streaming.spark_settings import configure
    from src.batch.backfill import read_lake_events, replay, verify

    spark = configure(SparkSession.builder.master("local[2]").appName("gold-backfill").config("spark.sql.session.timeZone", "UTC")).getOrCreate()
    try:
        events = read_lake_events(spark, lake, start, end).cache()
        totals = replay(events, ServingWriter(connect))
        conn = connect()
        try:
            result = verify(conn, events, start, end)
        finally:
            conn.close()
    finally:
        spark.stop()
    print(f"Range {start} to {end}: {totals['staged']} events replayed, {totals['inserted']} were missing in SQL Server.")
    print(f"Lake: {result['lake_events']} events, sum {result['lake_sum']}. SQL Server: {result['sql_events']} events, sum {result['sql_sum']}.")
    print("Lake and SQL Server match." if result["match"] else "They still differ: look for events in SQL Server that are not in the lake.")
    return 0 if result["match"] else 1


if __name__ == "__main__":
    sys.exit(run_cli(main, "gold backfill"))
