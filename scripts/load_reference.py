"""Create the SQL tables if missing and load the reference data into the dimension tables (safe to repeat)."""
import sys

import _common  # noqa: F401

from src.common.errors import run_cli
from src.common.reference import load_reference
from src.serving.db import apply_ddl, connect
from src.serving.reference_load import load_reference_into_sql


def main():
    conn = connect(autocommit=True)
    try:
        batches = apply_ddl(conn)
        counts = load_reference_into_sql(conn, load_reference())
    finally:
        conn.close()
    print(f"Tables ready ({batches} statements). Loaded {counts['sites']} sites, {counts['sensor_types']} sensor types, "
          f"{counts['devices']} devices, {counts['reason_codes']} reason codes.")


if __name__ == "__main__":
    sys.exit(run_cli(main, "reference load"))
