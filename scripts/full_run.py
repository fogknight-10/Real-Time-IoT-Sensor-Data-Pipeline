"""Automated end-to-end run with a recorded report (decision D50).

    python scripts/full_run.py                          # 300 s at 500 events/s, all steps, report
    python scripts/full_run.py --duration 60 --rate 100 # a shorter trial
    python scripts/full_run.py --step simulate --run-id 20261206-150000   # one step (what the Airflow DAG does)
    python scripts/full_run.py --report-only --run-id 20261206-150000

The pipeline and monitor services must be running first:
    docker compose --profile pipeline up -d pipeline monitor
The report goes to REPORT_ROOT/full/<run id>/ (default docs/testing/runs): report.md, report.json and one file per step.
Exit code 0 when every step passed, 1 otherwise.
"""
import argparse
import os
import sys
from pathlib import Path

import _common  # noqa: F401

from src.common.errors import ROOT, ConfigError, env_int, run_cli
from src.orchestration import full_run as fr
from src.serving.db import check_sql_ready, connect

SCRIPTS = Path(__file__).resolve().parent


def build_context(args):
    from confluent_kafka import Consumer

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    lake = Path(os.getenv("LAKE_ROOT") or ROOT / "data" / "lake")
    root = Path(os.getenv("REPORT_ROOT") or ROOT / "docs" / "testing" / "runs")

    def consumer():
        return Consumer({"bootstrap.servers": bootstrap, "group.id": "iot-full-run", "enable.auto.commit": False,
                         "log_level": 0, "socket.timeout.ms": 5000, "session.timeout.ms": 10000})

    return fr.make_context(
        args.run_id or fr.new_run_id(), root, lake=lake, sim_dir=Path(os.getenv("SIM_RUN_DIR") or ROOT / "data" / "sim_runs"),
        topic=os.getenv("RAW_TOPIC", "iot.sensor.raw"), scripts_dir=SCRIPTS, project_root=ROOT, duration=args.duration, rate=args.rate, lag_grace=args.lag_grace_seconds, ready_wait=args.ready_wait_seconds, dlq_topic=os.getenv("DLQ_TOPIC", "iot.sensor.dlq"),
        extra_field_pct=args.extra_field_pct, seed=args.seed, stale_after=float(env_int("HEARTBEAT_STALE_SECONDS", 25, minimum=5)),
        connect=lambda: connect(autocommit=False, timeout=10), consumer_factory=consumer, check_sql_ready=check_sql_ready)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--duration", type=int, default=int(os.getenv("FULL_RUN_SECONDS", fr.DEFAULT_DURATION)), help="seconds the simulator sends (default 300)")
    parser.add_argument("--lag-grace-seconds", type=float, default=float(os.getenv("FULL_RUN_LAG_GRACE_SECONDS", fr.DEFAULT_LAG_GRACE)),
                        help="start-up grace: lag readings in the first seconds after the simulator starts are shown but not judged (default 15; 0 = judge all)")
    parser.add_argument("--ready-wait-seconds", type=int, default=int(os.getenv("FULL_RUN_READY_WAIT_SECONDS", fr.READY_WAIT)),
                        help="how long preflight waits for the streaming job to be ready (default 120)")
    parser.add_argument("--rate", type=float, default=float(os.getenv("FULL_RUN_RATE", fr.DEFAULT_RATE)), help="events per second (default 500)")
    parser.add_argument("--extra-field-pct", type=float, default=fr.DEFAULT_EXTRA_FIELD_PCT, help="share of valid events with an extra field (default 1)")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--run-id", default="", help="run id; steps of one run must share it (default: the start time)")
    parser.add_argument("--step", choices=fr.STEPS, help="run only this step")
    parser.add_argument("--report-only", action="store_true", help="write the report from the stored steps")
    args = parser.parse_args(argv)
    if args.duration < 10:
        parser.error("--duration must be at least 10 seconds")
    if args.ready_wait_seconds < 1:
        parser.error("--ready-wait-seconds must be a whole number of seconds, 1 or more")
    if args.lag_grace_seconds < 0:
        parser.error("--lag-grace-seconds must be zero or greater")
    if args.rate <= 0:
        parser.error("--rate must be greater than zero")
    if (args.step or args.report_only) and not args.run_id:
        parser.error("--step and --report-only need --run-id (the id of the run they belong to)")
    return args


def main(argv=None):
    args = parse_args(argv)
    ctx = build_context(args)
    if args.report_only:
        path, ok = fr.write_report(ctx)
        print(f"Report written to {path}")
        return 0 if ok else 1
    names = [args.step] if args.step else list(fr.STEPS)
    all_ok = True
    for name in names:
        print(f"[{name}] running ...", flush=True)
        record = fr.run_step(ctx, name)
        print(f"[{name}] {record.status}: {record.summary}", flush=True)
        all_ok = all_ok and record.ok
    if not args.step:
        path, ok = fr.write_report(ctx)
        print(f"Report written to {path}")
        all_ok = all_ok and ok
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(run_cli(main, "full run"))
