"""SQL Server access for the serving layer: connection, DDL, readiness check."""

import os
import re
from pathlib import Path

from src.common.errors import ConfigError, DependencyError

SQL_DIR = Path(__file__).resolve().parent / "sql"
_GO = re.compile(r"^\s*GO\s*$", re.IGNORECASE | re.MULTILINE)

REQUIRED_TABLES = ("dw.fact_sensor_reading", "dw.dim_device", "dw.agg_sensor_1min_site",
                   "dw.agg_sensor_1min_device", "ops.dlq_event", "ops.health_check", "ops.batch_job_run")


def connection_string(database=None):
    return (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.getenv('MSSQL_HOST', 'sqlserver')},{os.getenv('MSSQL_PORT', '1433')};"
        f"DATABASE={database or os.getenv('MSSQL_DATABASE', 'iot_capstone')};"
        f"UID={os.getenv('MSSQL_USER', 'sa')};PWD={os.getenv('MSSQL_SA_PASSWORD', '')};"
        "TrustServerCertificate=yes"
    )


def connect(database=None, *, autocommit=False, timeout=10):
    import pyodbc  # imported here so tests and tools that never touch SQL do not need the driver

    return pyodbc.connect(connection_string(database), autocommit=autocommit, timeout=timeout)


def split_batches(sql_text):
    """Split a script on GO lines (pyodbc cannot run GO)."""
    return [part.strip() for part in _GO.split(sql_text) if part.strip()]


def apply_ddl(conn, folder=None):
    """Run every .sql file in order; each statement only creates what is missing. Returns the batch count."""
    folder = Path(folder) if folder else SQL_DIR
    files = sorted(folder.glob("*.sql"))
    if not files:
        raise ConfigError("E-CFG-002", f"No SQL files found in {folder}.", "Restore src/serving/sql from the repository.")
    count = 0
    cursor = conn.cursor()
    for path in files:
        for batch in split_batches(path.read_text(encoding="utf-8")):
            cursor.execute(batch)
            count += 1
    return count


def check_sql_ready(connect_fn=None):
    """Fail fast with a plain message if SQL Server is down or the tables are missing."""
    conn = (connect_fn or connect)()
    try:
        cursor = conn.cursor()
        missing = []
        for table in REQUIRED_TABLES:
            row = cursor.execute("SELECT OBJECT_ID(?, 'U')", table).fetchone()
            if row is None or row[0] is None:
                missing.append(table)
        if missing:
            raise DependencyError(
                "E-DEP-006", f"SQL Server is reachable but these tables are missing: {', '.join(missing)}.",
                "Run: python scripts/init_db.py (it creates the tables and loads the reference data).")
    finally:
        conn.close()
