"""Manual DAG that proves Airflow can reach Kafka, SQL Server, Spark and the Parquet folder.

Trigger it from the Airflow UI. Real pipeline DAGs (gold_backfill, Great Expectations validation,
DLQ reprocessing) go in this folder too; run their code with the jobs virtualenv, like below.
Start every command with `umask 000 &&` so files Airflow writes to data/ can also be changed by you in the dev container.
"""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

JOBS_PYTHON = "/home/airflow/jobs-venv/bin/python"
PROJECT = "/opt/airflow/project"

with DAG(
    dag_id="capstone_healthcheck",
    start_date=datetime(2026, 10, 1),
    schedule=None,
    catchup=False,
    tags=["capstone"],
):
    BashOperator(task_id="smoke_test", bash_command=f"umask 000 && {JOBS_PYTHON} {PROJECT}/scripts/smoke_test.py")

    # Template for later (create the scripts first):
    # gold_backfill = BashOperator(task_id="gold_backfill", bash_command=f"umask 000 && {JOBS_PYTHON} {PROJECT}/src/batch/gold_backfill.py")
    # ge_validate   = BashOperator(task_id="ge_validate",   bash_command=f"umask 000 && {JOBS_PYTHON} {PROJECT}/src/data_quality/ge_validate.py")
    # gold_backfill >> ge_validate
