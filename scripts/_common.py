"""Shared helpers for the setup scripts (connection settings come from environment variables)."""
import os
import sys
from pathlib import Path

# Let scripts import the shared project modules (src/common) when run as "python scripts/x.py".
_ROOT = str(Path(__file__).resolve().parents[1])
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


def sql_connection_string(database=None):
    return (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.getenv('MSSQL_HOST', 'sqlserver')},{os.getenv('MSSQL_PORT', '1433')};"
        f"DATABASE={database or os.getenv('MSSQL_DATABASE', 'iot_capstone')};"
        f"UID={os.getenv('MSSQL_USER', 'sa')};PWD={os.getenv('MSSQL_SA_PASSWORD', '')};"
        "TrustServerCertificate=yes"
    )


def parquet_root():
    return os.path.abspath(os.getenv("LAKE_ROOT", "./data/lake"))
