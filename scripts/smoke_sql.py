"""Prove the SQL layer works on the real SQL Server (run once in the dev container, after the stack is up).

    python scripts/smoke_sql.py          # creates the tables if needed, runs the checks, cleans up
    python scripts/smoke_sql.py --keep   # leave the test rows in place

What it checks, using test rows dated 2000-01-01 so they never show on the dashboard:
  * the DDL and the reference load can run (twice),
  * a batch of facts is stored once, and the same batch sent again (a Spark retry) changes nothing,
  * the 1-minute site and device aggregates count each fact once, also after the retry,
  * served_ts is set by SQL Server, a late fact sets last_corrected_at,
  * a dead letter is stored once, also after a retry,
  * a device that is not in the reference data is refused with a plain message.
"""
import sys
import uuid

import _common  # noqa: F401  (puts the project root on sys.path, loads .env)

from src.common.errors import ConfigError, run_cli
from src.common.reference import load_reference
from src.serving.db import apply_ddl, connect
from src.serving.reference_load import load_reference_into_sql
from src.serving.writer import ServingWriter

RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append(ok)
    print(f"  {'OK  ' if ok else 'FAIL'} {name}" + (f"  ({detail})" if detail else ""))


def scalar(cursor, sql, *params):
    return cursor.execute(sql, *params).fetchone()[0]


def main():
    keep = "--keep" in sys.argv
    admin = connect(autocommit=True)
    cur = admin.cursor()
    print("Creating tables and loading reference data (twice, to prove it can be repeated)")
    apply_ddl(admin)
    load_reference_into_sql(admin, load_reference())
    counts = load_reference_into_sql(admin, load_reference())
    check("dimension tables loaded", scalar(cur, "SELECT COUNT(*) FROM dw.dim_device") == counts["devices"],
          f"{counts['devices']} devices")
    check("one row per device after loading twice",
          scalar(cur, "SELECT COUNT(*) - COUNT(DISTINCT device_id) FROM dw.dim_device") == 0)

    ids = [str(uuid.uuid4()) for _ in range(3)]
    rows = [
        (ids[0], "S01T01", "2000-01-01 00:00:10.000", "2000-01-01 00:00:10.500", 20.0, 0),
        (ids[1], "S01T01", "2000-01-01 00:00:20.000", "2000-01-01 00:00:20.500", 22.0, 0),
        (ids[2], "S01T01", "2000-01-01 00:01:10.000", "2000-01-01 00:04:10.000", 30.0, 1),   # late
    ]
    writer = ServingWriter(connect)
    print("Writing a batch of 3 facts, then the same batch again")
    first = writer.write_facts(rows)
    second = writer.write_facts(rows)
    check("first batch inserted 3 new facts", first["inserted"] == 3, str(first))
    check("the same batch sent again inserted nothing", second["inserted"] == 0, str(second))
    check("facts stored once", scalar(cur, "SELECT COUNT(*) FROM dw.fact_sensor_reading WHERE event_id IN (?,?,?)", *ids) == 3)

    window = "window_start >= '2000-01-01' AND window_start < '2000-01-02'"
    site = cur.execute(f"SELECT window_start, reading_count, sum_value, min_value, max_value, last_corrected_at "
                       f"FROM dw.agg_sensor_1min_site WHERE {window} ORDER BY window_start").fetchall()
    check("site aggregate has two 1-minute windows", len(site) == 2, f"{len(site)} rows")
    if len(site) == 2:
        check("window 00:00 counts 2 readings, sum 42, min 20, max 22",
              (site[0][1], float(site[0][2]), float(site[0][3]), float(site[0][4])) == (2, 42.0, 20.0, 22.0), str(site[0][1:5]))
        check("window 00:01 counts 1 reading (not double counted after the retry)", site[1][1] == 1, f"count {site[1][1]}")
        check("a late fact sets last_corrected_at; on-time windows leave it empty",
              site[0][5] is None and site[1][5] is not None)
    device = scalar(cur, f"SELECT SUM(reading_count) FROM dw.agg_sensor_1min_device WHERE {window}")
    check("device aggregate counts 3 readings in total", device == 3, f"{device}")
    served = scalar(cur, "SELECT COUNT(*) FROM dw.fact_sensor_reading WHERE event_id IN (?,?,?) AND served_ts IS NOT NULL", *ids)
    check("served_ts was set by SQL Server on every fact", served == 3)

    print("Writing one dead letter twice")
    dlq = [("OUT_OF_RANGE", "The sensor value is outside the allowed range for its sensor type.", ids[0], "{}", 0, 99, 424242,
            "2000-01-01 00:00:30.000")]
    writer.write_dlq(dlq)
    writer.write_dlq(dlq)
    check("dead letter stored once", scalar(cur, "SELECT COUNT(*) FROM ops.dlq_event WHERE kafka_partition = 99 AND kafka_offset = 424242") == 1)

    print("Sending a device that is not in the reference data")
    try:
        writer.write_facts([(str(uuid.uuid4()), "S99T99", "2000-01-01 00:00:10.000", "2000-01-01 00:00:10.500", 1.0, 0)])
        check("unknown device refused", False, "no error raised")
    except ConfigError as exc:
        check("unknown device refused with a plain message", "S99T99" in exc.message)

    if not keep:
        print("Cleaning up the test rows")
        cur.execute("DELETE FROM dw.fact_sensor_reading WHERE event_id IN (?,?,?)", *ids)
        cur.execute(f"DELETE FROM dw.agg_sensor_1min_site WHERE {window}")
        cur.execute(f"DELETE FROM dw.agg_sensor_1min_device WHERE {window}")
        cur.execute("DELETE FROM ops.dlq_event WHERE kafka_partition = 99 AND kafka_offset = 424242")
    admin.close()
    failed = RESULTS.count(False)
    print("All SQL checks passed." if not failed else f"{failed} check(s) failed.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(run_cli(main, "SQL smoke test"))
