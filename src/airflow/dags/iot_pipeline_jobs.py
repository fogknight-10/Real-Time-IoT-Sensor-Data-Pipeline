"""Batch DAGs for the IoT sensor pipeline: reference load, data quality, gold_backfill, daily counters.

Every job runs through scripts/run_batch_job.py, which records the result of each run (JSON file, day summary,
ops.batch_job_run; decision D50) and passes the job's exit code on, so a failed job is still a failed task.

Every command runs the scripts from /workspaces/capstone, NOT /opt/airflow/project: Spark's file sink records
absolute paths, so the lake must be read from the same path the streaming job wrote it from (decision D24).
Commands start with `umask 000 &&` so files Airflow writes can also be changed from the dev container.

iot_batch_cycle runs the whole batch scope in order (daily, or on demand) and writes one report for the run.
The three small DAGs stay for running one job on its own.
"""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

JOBS_PYTHON = "/home/airflow/jobs-venv/bin/python"
PROJECT = "/workspaces/capstone"
START = datetime(2026, 12, 1)
RUN_ID = "{{ run_id }}"


def run(script, *args):
    """A job, run and recorded under the name of its script."""
    name = script.removesuffix(".py")
    tail = " ".join(args)
    return (f"umask 000 && cd {PROJECT} && {JOBS_PYTHON} {PROJECT}/scripts/run_batch_job.py "
            f"--job {name} --run-id \"{RUN_ID}\" -- {script} {tail}").strip()


def report():
    return f"umask 000 && cd {PROJECT} && {JOBS_PYTHON} {PROJECT}/scripts/run_batch_job.py --report --run-id \"{RUN_ID}\""


with DAG(dag_id="iot_reference_load", start_date=START, schedule=None, catchup=False, tags=["iot", "reference"]):
    BashOperator(task_id="load_reference", bash_command=run("load_reference.py"))

with DAG(dag_id="iot_dq_validation", start_date=START, schedule="@hourly", catchup=False, max_active_runs=1, tags=["iot", "quality"]):
    BashOperator(task_id="validate_today", bash_command=run("run_dq.py", "--day", "{{ ds }}"))

with DAG(dag_id="iot_gold_backfill", start_date=START, schedule="30 0 * * *", catchup=False, max_active_runs=1, tags=["iot", "backfill"]):
    backfill = BashOperator(task_id="gold_backfill", bash_command=run("gold_backfill.py", "--from", "{{ macros.ds_add(ds, -1) }}", "--to", "{{ ds }}"))
    metrics = BashOperator(task_id="daily_metrics", bash_command=run("compute_metrics.py", "--day", "{{ macros.ds_add(ds, -1) }}"))
    backfill >> metrics

# The whole batch scope in order: reference data, replay lake to SQL, daily counters, data quality, then the report.
with DAG(dag_id="iot_batch_cycle", start_date=START, schedule="0 2 * * *", catchup=False, max_active_runs=1,
         tags=["iot", "batch", "report"], doc_md="Reference load, gold_backfill, daily counters, data quality and a result report."):
    load = BashOperator(task_id="load_reference", bash_command=run("load_reference.py"))
    fill = BashOperator(task_id="gold_backfill", bash_command=run("gold_backfill.py", "--from", "{{ macros.ds_add(ds, -1) }}", "--to", "{{ ds }}"))
    counters = BashOperator(task_id="daily_metrics", bash_command=run("compute_metrics.py", "--day", "{{ macros.ds_add(ds, -1) }}"))
    quality = BashOperator(task_id="data_quality", bash_command=run("run_dq.py", "--day", "{{ macros.ds_add(ds, -1) }}"))
    write_report = BashOperator(task_id="batch_report", bash_command=report(), trigger_rule="all_done")
    load >> fill >> counters >> quality >> write_report
