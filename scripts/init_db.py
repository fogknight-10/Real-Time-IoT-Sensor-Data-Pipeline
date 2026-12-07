"""Create the iot_capstone database and the read-only Grafana login. Safe to re-run.

Waits up to ~2 minutes for SQL Server to accept logins (it starts slowly).
"""
import os
import re
import sys
import time

import pyodbc

from _common import sql_connection_string
from src.common.errors import run_cli
from src.common.reference import load_reference
from src.serving.db import apply_ddl, connect as db_connect
from src.serving.reference_load import load_reference_into_sql

DB = os.getenv("MSSQL_DATABASE", "iot_capstone")
GUSER = os.getenv("GRAFANA_DB_USER", "grafana_reader")
GPASS = os.getenv("GRAFANA_DB_PASSWORD", "Grafana_Dev_2026")

for name in (DB, GUSER):
    if not re.fullmatch(r"[A-Za-z0-9_]+", name):
        sys.exit(f"Invalid name: {name!r} (letters, digits and underscore only)")


def connect():
    last = None
    for _ in range(24):
        try:
            return pyodbc.connect(sql_connection_string("master"), timeout=10, autocommit=True)
        except pyodbc.Error as exc:
            if "Login failed" in str(exc):
                raise  # a wrong password will not fix itself: stop now with a clear message
            last = exc
            time.sleep(5)
    raise last  # run_cli explains "SQL Server is not reachable"


def main():
    conn = connect()
    cur = conn.cursor()
    cur.execute(f"IF DB_ID(N'{DB}') IS NULL CREATE DATABASE [{DB}]")
    cur.execute(
        f"IF SUSER_ID(N'{GUSER}') IS NULL CREATE LOGIN [{GUSER}] "
        f"WITH PASSWORD = N'{GPASS.replace(chr(39), chr(39) * 2)}', CHECK_POLICY = OFF"
    )
    cur.execute(f"USE [{DB}]")
    cur.execute(f"IF USER_ID(N'{GUSER}') IS NULL CREATE USER [{GUSER}] FOR LOGIN [{GUSER}]")
    cur.execute(f"ALTER ROLE db_datareader ADD MEMBER [{GUSER}]")
    print(f"Database '{DB}' ready; read-only login '{GUSER}' ready.")

    # Tables and reference data (safe to run again).
    work = db_connect(DB, autocommit=True)
    try:
        batches = apply_ddl(work)
        counts = load_reference_into_sql(work, load_reference())
    finally:
        work.close()
    print(f"Tables ready ({batches} statements). Reference data: {counts['sites']} sites, "
          f"{counts['sensor_types']} sensor types, {counts['devices']} devices, {counts['reason_codes']} reason codes.")


if __name__ == "__main__":
    sys.exit(run_cli(main, "database setup"))
