"""The Airflow DAG file: it cannot be imported here (no Airflow), so it is checked as source."""
import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DAG_FILE = ROOT / "src/airflow/dags/iot_pipeline_jobs.py"
TEXT = DAG_FILE.read_text(encoding="utf-8")


def test_the_file_is_valid_python_and_declares_the_expected_dags():
    ast.parse(TEXT)
    assert set(re.findall(r'dag_id="([a-z_]+)"', TEXT)) == {"iot_reference_load", "iot_dq_validation", "iot_gold_backfill", "iot_batch_cycle"}


def test_every_script_a_dag_runs_exists():
    scripts = set(re.findall(r'run\("([a-z_]+\.py)"', TEXT))
    assert scripts == {"load_reference.py", "run_dq.py", "gold_backfill.py", "compute_metrics.py"}
    for name in scripts:
        assert (ROOT / "scripts" / name).is_file(), name


def test_jobs_run_from_the_path_the_streaming_job_writes_the_lake_from():
    assert 'PROJECT = "/workspaces/capstone"' in TEXT and "/opt/airflow/project" not in TEXT.replace("NOT /opt/airflow/project", "")


def test_the_script_arguments_are_the_ones_the_scripts_accept():
    for script, flags in (("run_dq.py", ["--day"]), ("gold_backfill.py", ["--from", "--to"]), ("compute_metrics.py", ["--day"])):
        source = (ROOT / "scripts" / script).read_text(encoding="utf-8")
        for flag in flags:
            assert f'"{flag}"' in source, (script, flag)
            assert f'"{flag}"' in TEXT, (script, flag)


def test_every_script_is_valid_python_and_uses_the_shared_error_handler():
    for name in ("load_reference.py", "run_dq.py", "gold_backfill.py", "compute_metrics.py", "smoke_sql.py"):
        source = (ROOT / "scripts" / name).read_text(encoding="utf-8")
        ast.parse(source)
        assert "run_cli(" in source, name


FULL_RUN_TEXT = (ROOT / "src/airflow/dags/iot_full_run.py").read_text(encoding="utf-8")


def test_every_batch_job_runs_through_the_recorder_and_keeps_the_exit_code():
    assert "scripts/run_batch_job.py" in TEXT and "--job" in TEXT and "--run-id" in TEXT
    assert 'bash_command="python' not in TEXT
    runner = (ROOT / "scripts/run_batch_job.py").read_text(encoding="utf-8")
    for flag in ("--job", "--run-id", "--report"):
        assert f'"{flag}"' in runner, flag
    assert "return code" in runner


def test_the_batch_cycle_runs_the_four_jobs_in_order_and_always_writes_its_report():
    ast.parse(TEXT)
    order = re.search(r"load >> fill >> counters >> quality >> write_report", TEXT)
    assert order, "the cycle must be load >> gold_backfill >> metrics >> data quality >> report"
    assert re.search(r'task_id="batch_report".*trigger_rule="all_done"', TEXT)


def test_the_full_run_dag_has_one_task_per_step_and_a_report_that_runs_after_a_failure():
    from src.orchestration.full_run import STEPS
    ast.parse(FULL_RUN_TEXT)
    assert 'dag_id="iot_full_run"' in FULL_RUN_TEXT
    assert re.search(r'STEPS = \(([^)]*)\)', FULL_RUN_TEXT).group(1).replace('"', "").replace(" ", "").split(",") == list(STEPS)
    assert 'task_id="report"' in FULL_RUN_TEXT and 'trigger_rule="all_done"' in FULL_RUN_TEXT
    assert 'PROJECT = "/workspaces/capstone"' in FULL_RUN_TEXT and "/opt/airflow/project" not in FULL_RUN_TEXT.replace("NOT /opt/airflow/project", "")


def test_the_full_run_dag_only_uses_arguments_the_script_accepts():
    script = (ROOT / "scripts/full_run.py").read_text(encoding="utf-8")
    for flag in re.findall(r"--[a-z-]+", FULL_RUN_TEXT.split("COMMON =", 1)[1].split("def command", 1)[0]) + ["--step", "--report-only"]:
        assert f'"{flag}"' in script, flag
    for param in ("duration_seconds", "rate", "extra_field_pct"):
        assert f"params.{param}" in FULL_RUN_TEXT and f'"{param}"' in FULL_RUN_TEXT
