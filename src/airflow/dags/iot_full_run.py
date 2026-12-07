"""Full end-to-end run, orchestrated by Airflow, with a recorded report (decision D50).

Trigger it from the Airflow UI ("Trigger DAG w/ config") with the run length, rate and lag grace, default 300 s at 500 events/s and 15 s.
The pipeline and monitor services must already be running (docker compose --profile pipeline up -d pipeline monitor);
Airflow does not control Docker, so the first task checks this and says so when something is down.

One task per step of scripts/full_run.py. All steps share one run id, so they write into one folder:
docs/testing/runs/full/<run id>/ (report.md, report.json, one file per step). The report task runs even when a step failed.
Commands run from /workspaces/capstone for the same reason as in iot_pipeline_jobs.py (decision D24).
"""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

JOBS_PYTHON = "/home/airflow/jobs-venv/bin/python"
PROJECT = "/workspaces/capstone"
STEPS = ("preflight", "baseline", "simulate", "drain", "reconcile_lake", "reconcile_sql", "batch_jobs", "kpis")
COMMON = ('--run-id "{{ run_id | replace(\':\', \'-\') | replace(\'+\', \'-\') }}" '
          '--duration {{ params.duration_seconds }} --lag-grace-seconds {{ params.lag_grace_seconds }} --ready-wait-seconds {{ params.ready_wait_seconds }} --rate {{ params.rate }} --extra-field-pct {{ params.extra_field_pct }}')


def command(*args):
    return f"umask 000 && cd {PROJECT} && {JOBS_PYTHON} {PROJECT}/scripts/full_run.py {COMMON} {' '.join(args)}".strip()


with DAG(
    dag_id="iot_full_run",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"duration_seconds": Param(300, type="integer", minimum=10, description="Seconds the simulator sends events"),
            "lag_grace_seconds": Param(15, type="number", minimum=0, description="Start-up seconds whose consumer-lag readings are shown but not judged"),
            "ready_wait_seconds": Param(120, type="integer", minimum=1, description="Seconds preflight waits for the streaming job to be ready"),
            "rate": Param(500, type="number", minimum=1, description="Events per second"),
            "extra_field_pct": Param(1, type="number", minimum=0, maximum=100, description="Share of valid events with an extra field")},
    tags=["iot", "full-run", "report"],
    doc_md="End-to-end run: simulator, Kafka, Spark, SQL Server, reconciliation, batch jobs, KPIs and a report.",
):
    tasks = [BashOperator(task_id=step, bash_command=command("--step", step)) for step in STEPS]
    report = BashOperator(task_id="report", bash_command=command("--report-only"), trigger_rule="all_done")
    for earlier, later in zip(tasks, tasks[1:]):
        earlier >> later
    tasks[-1] >> report
    for task in tasks[:-1]:
        task >> report
