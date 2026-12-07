"""Run one batch script and record its result (JSON file, day summary, ops.batch_job_run).

    python scripts/run_batch_job.py --job gold_backfill --run-id "$RUN" -- gold_backfill.py --from 2026-12-05 --to 2026-12-06
    python scripts/run_batch_job.py --report --run-id "$RUN"      # write the report of one Airflow run

The script after `--` is a file in scripts/. Its exit code is returned unchanged.
Records go to REPORT_ROOT (default docs/testing/runs), folder batch/<day>/.
"""
import argparse
import os
import sys
from pathlib import Path

import _common  # noqa: F401

from src.common.errors import ROOT, ConfigError, run_cli
from src.orchestration.batch_log import run_job, write_cycle_report
from src.serving.db import connect

SCRIPTS = Path(__file__).resolve().parent


def report_root():
    return Path(os.getenv("REPORT_ROOT") or ROOT / "docs" / "testing" / "runs")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--job", help="name to record the run under")
    parser.add_argument("--run-id", default="", help="the Airflow run id (links the records of one run)")
    parser.add_argument("--report", action="store_true", help="write the report of --run-id instead of running a job")
    parser.add_argument("--timeout", type=float, default=None, help="seconds before the job is stopped")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="-- script.py and its arguments")
    args = parser.parse_args()
    if args.report:
        if not args.run_id:
            raise ConfigError("E-CFG-001", "--report needs --run-id.", "Give the run id of the Airflow run.")
        path, ok = write_cycle_report(args.run_id, report_root())
        print(f"Report written to {path}")
        return 0 if ok else 1
    command = [c for c in args.command if c != "--"] if args.command and args.command[0] == "--" else args.command
    if not args.job or not command:
        raise ConfigError("E-CFG-001", "Give --job and the script to run after --.", "Example: --job gold_backfill -- gold_backfill.py")
    script = SCRIPTS / command[0]
    if not script.is_file():
        raise ConfigError("E-CFG-002", f"There is no script {command[0]} in scripts/.", "Use the file name of a script in scripts/.")
    record, code = run_job(args.job, [sys.executable, str(script), *command[1:]], run_id=args.run_id,
                           report_root=report_root(), cwd=str(ROOT), timeout=args.timeout, connect_fn=lambda: connect(autocommit=False, timeout=5))
    for line in record.output_tail:
        print(line)
    print(f"{record.name}: {record.status} in {record.seconds} s - {record.summary}")
    return code


if __name__ == "__main__":
    sys.exit(run_cli(main, "batch job runner"))
