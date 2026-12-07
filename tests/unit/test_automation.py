"""Recorded batch jobs and the automated full run (decision D50). Everything runs against stand-ins: no Docker."""
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from src.orchestration import batch_log, full_run as fr
from src.orchestration.records import (
    FAIL, OK, SKIPPED, StepRecord, clean, run_command, safe_name, stamp, tail, timed_step,
)

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)


# ---- records
def test_a_crashing_step_is_recorded_as_failed_and_passwords_never_reach_the_record():
    def boom():
        raise RuntimeError("login failed PWD=Secret123;x")
    record = timed_step("x", "X", boom)
    assert record.status == FAIL and "Secret123" not in record.summary and "PWD=***" in record.summary


def test_clean_tail_and_names():
    assert clean("DRIVER=x;PWD=abc;UID=sa") == "DRIVER=x;PWD=***;UID=sa"
    assert tail("a\n\nb\nc\n", 2) == ["b", "c"]
    assert safe_name("manual__2026-12-06T10:00:00+00:00") == "manual__2026-12-06T10-00-00-00-00"
    assert StepRecord.from_dict(StepRecord("a", "A", OK).to_dict()).name == "a"


def test_run_command_reports_timeout_and_missing_programs():
    assert run_command([sys.executable, "-c", "import time; time.sleep(5)"], timeout=0.3)[0] == 124
    assert run_command(["no-such-program-xyz"])[0] == 127
    code, out = run_command([sys.executable, "-c", "print('hi')"])
    assert code == 0 and out.strip() == "hi"


# ---- recorded batch jobs
class FakeConn:
    def __init__(self, fail=False, rules=None):
        self.fail, self.rules, self.calls, self.closed = fail, rules or [], [], False

    def cursor(self):
        return self

    def execute(self, query, *params):
        if self.fail:
            raise OSError("SQL Server is down")
        self.calls.append((query, params))
        self.result = next((value for needle, value in self.rules if needle in query), None)
        return self

    def fetchone(self):
        return self.result

    def fetchall(self):
        return self.result or []

    def commit(self):
        pass

    def close(self):
        self.closed = True


def script(tmp_path, body):
    path = tmp_path / "job.py"
    path.write_text(body, encoding="utf-8")
    return [sys.executable, str(path)]


def test_a_passing_job_is_recorded_in_a_file_a_summary_and_sql(tmp_path):
    conn = FakeConn()
    record, code = batch_log.run_job("gold_backfill", script(tmp_path, "print('replayed 10 events')"), run_id="r1",
                                     report_root=tmp_path / "reports", connect_fn=lambda: conn)
    assert code == 0 and record.status == OK and record.summary == "replayed 10 events"
    day = next((tmp_path / "reports" / "batch").iterdir())
    saved = json.loads(next(day.glob("*gold_backfill.json")).read_text(encoding="utf-8"))
    assert saved["run_id"] == "r1" and saved["status"] == OK
    assert "gold_backfill" in (day / "summary.md").read_text(encoding="utf-8")
    query, params = conn.calls[0]
    assert query == batch_log.INSERT_BATCH and params[0] == "gold_backfill" and params[1] == "r1" and params[5] == OK and params[6] == 0
    assert conn.closed


def test_a_failing_job_keeps_its_exit_code_and_the_error_line_is_the_outcome(tmp_path):
    body = "import sys\nprint('starting')\nprint('ERROR [E-DEP-002] SQL Server is not reachable.')\nsys.exit(3)"
    record, code = batch_log.run_job("run_dq", script(tmp_path, body), report_root=tmp_path)
    assert code == 3 and record.status == FAIL and record.summary.startswith("ERROR [E-DEP-002]")


def test_a_sql_problem_while_recording_never_changes_the_job_result(tmp_path):
    record, code = batch_log.run_job("compute_metrics", script(tmp_path, "print('ok')"), report_root=tmp_path,
                                     connect_fn=lambda: FakeConn(fail=True))
    assert code == 0 and record.status == OK


def test_an_unwritable_report_folder_never_changes_the_job_result(tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("x", encoding="utf-8")
    record, code = batch_log.run_job("x", script(tmp_path, "print('ok')"), report_root=blocker)
    assert code == 0


def test_the_cycle_report_lists_only_the_jobs_of_its_run_in_order(tmp_path):
    for run, job in (("r1", "load_reference"), ("r1", "gold_backfill"), ("r2", "run_dq")):
        batch_log.run_job(job, script(tmp_path, f"print('{job} done')"), run_id=run, report_root=tmp_path)
    path, ok = batch_log.write_cycle_report("r1", tmp_path)
    text = path.read_text(encoding="utf-8")
    assert ok and "load_reference" in text and "gold_backfill" in text and "run_dq" not in text
    _, none_ok = batch_log.write_cycle_report("unknown", tmp_path)
    assert none_ok is False


def test_the_batch_table_ddl_matches_the_insert_and_is_a_required_table():
    ddl = (ROOT / "src/serving/sql/005_batch_runs.sql").read_text(encoding="utf-8")
    columns = re.search(r"INSERT INTO ops\.batch_job_run \(([^)]*)\)", batch_log.INSERT_BATCH).group(1).replace(" ", "").split(",")
    for column in columns:
        assert re.search(rf"\b{column}\b", ddl), column
    from src.serving.db import REQUIRED_TABLES
    assert "ops.batch_job_run" in REQUIRED_TABLES


# ---- full run
def make_ctx(tmp_path, **overrides):
    sim = tmp_path / "sim"
    sim.mkdir(exist_ok=True)
    values = dict(lake=tmp_path / "lake", sim_dir=sim, topic="iot.sensor.raw", scripts_dir=ROOT / "scripts", project_root=ROOT,
                  duration=300, rate=500.0, clock=lambda: NOW, sleep=lambda _s: None)
    values.update(overrides)
    return fr.make_context("run1", tmp_path / "reports", **values)


def manifest_file(tmp_path, started=NOW, **expected):
    base = {"dlq_by_reason_code": {"OUT_OF_RANGE": 2}, "dlq_total": 2, "late_events": 1, "duplicates_dropped": 1,
            "valid_unique_events": 5, "extra_fields_dropped": 1}
    base.update(expected)
    data = {"run_id": "s1", "started_at": stamp(started), "ended_at": stamp(started + timedelta(seconds=300)),
            "events_queued": 10, "events_delivered": 10, "events_not_delivered": 0,
            "delivered": {"normal": 3, "late": 1, "extra_field": 1, "duplicate": 1, "out_of_range": 2, "malformed:null_field": 2},
            "expected_after_pipeline": base}
    path = tmp_path / "sim" / "s1.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def test_kpi_rows_say_met_not_met_and_never_turn_a_missing_number_into_a_pass():
    good = {"rate": 500, "achieved_rate": 480.0, "latency_p50": 2.0, "latency_p95": 4.0, "freshness_gap": 3.0, "lag_max_s": 1.0, "lag_median_s": 0.9,
            "uptime": {"kafka": 100.0, "sql_server": 100.0, "streaming_job": 99.5}}
    assert {r["result"] for r in fr.kpi_rows(good)} == {"met", "for information"}
    median = next(r for r in fr.kpi_rows(good) if "median after" in r["kpi"])
    assert median["measured"] == "0.9 s" and "no target" in median["target"]
    bad = {**good, "latency_p95": 12.0, "uptime": {"kafka": 100.0, "sql_server": 90.0}, "lag_max_s": None}
    results = {r["kpi"]: r["result"] for r in fr.kpi_rows(bad)}
    assert results["Latency 95th percentile"] == "NOT met" and results["Consumer lag (oldest waiting message, highest after the first 15 s)"] == "not measured"
    assert results["Uptime sql_server (checks that passed)"] == "NOT met" and results["Uptime streaming_job (checks that passed)"] == "not measured"


class Consumer:
    def __init__(self, fail=False):
        self.fail = fail

    def list_topics(self, topic, timeout=5):
        if self.fail:
            raise RuntimeError("no broker")
        return type("M", (), {"topics": {topic: type("T", (), {"partitions": {0: 1, 1: 1}})()}})()

    def get_watermark_offsets(self, tp, timeout=5):
        return (0, 100)

    def close(self):
        pass


def write_commit(ctx, age_seconds=3, batch=7):
    """A committed batch of serve_facts, its commit file written age_seconds before NOW."""
    import os
    folder = ctx.lake / "_checkpoints" / "serve_facts"
    (folder / "commits").mkdir(parents=True, exist_ok=True)
    (folder / "offsets").mkdir(parents=True, exist_ok=True)
    (folder / "offsets" / str(batch)).write_text('v1\n{}\n{"iot.sensor.raw":{"0":100,"1":100}}\n', encoding="utf-8")
    commit = folder / "commits" / str(batch)
    commit.write_text("v1\n{}\n", encoding="utf-8")
    os.utime(commit, (NOW.timestamp() - age_seconds,) * 2)


def write_heartbeat(ctx, age_seconds=1, stopped=False, commit_age=3):
    from src.streaming.liveness import heartbeat_path
    if commit_age is not None:
        write_commit(ctx, commit_age)
    path = heartbeat_path(ctx.lake)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"written_at": (NOW - timedelta(seconds=age_seconds)).isoformat(), "all_active": True, "stopped": stopped}), encoding="utf-8")


def test_preflight_passes_when_everything_is_up_and_names_the_command_when_not(tmp_path):
    ctx = make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("health_check", (5,))]), consumer_factory=Consumer, check_sql_ready=lambda c: None)
    write_heartbeat(ctx)
    ok = fr.step_preflight(ctx)
    assert ok.status == OK and all(c["ok"] for c in ok.details["checks"])
    write_heartbeat(ctx, age_seconds=600)
    down = fr.step_preflight(make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("health_check", (5,))]),
                                      consumer_factory=lambda: Consumer(fail=True), check_sql_ready=lambda c: None))
    assert down.status == FAIL and "docker compose --profile pipeline up -d pipeline monitor" in down.summary
    names = {c["check"] for c in down.details["checks"] if not c["ok"]}
    assert names == {"Kafka topic", "Streaming job heartbeat"}


def test_preflight_fails_when_the_monitor_has_written_nothing(tmp_path):
    ctx = make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("health_check", (None,))]), consumer_factory=Consumer, check_sql_ready=lambda c: None)
    write_heartbeat(ctx)
    record = fr.step_preflight(ctx)
    assert record.status == FAIL and [c["check"] for c in record.details["checks"] if not c["ok"]] == ["Monitor"]


def test_baseline_stores_the_start_time_and_the_counts(tmp_path):
    ctx = make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("fact_sensor_reading", (7,)), ("dlq_event", (3,))]))
    record = fr.step_baseline(ctx)
    state = ctx.state()
    assert record.ok and state["started_at"] == stamp(NOW) and state["facts_before"] == 7 and state["dlq_before"] == 3


def test_simulate_finds_the_manifest_of_this_run_and_reports_delivery(tmp_path):
    ctx = make_ctx(tmp_path)
    ctx.save_state(started_at=stamp(NOW))
    manifest_file(tmp_path, started=NOW + timedelta(seconds=1))
    old = tmp_path / "sim" / "old.json"
    old.write_text(json.dumps({"started_at": stamp(NOW - timedelta(days=1)), "ended_at": stamp(NOW - timedelta(days=1))}), encoding="utf-8")
    seen = {}

    def runner(argv, cwd=None, timeout=None):
        seen["argv"], seen["timeout"] = argv, timeout
        return 0, "Simulator stopped: 10 queued, 10 delivered, 0 not delivered"
    ctx.runner = runner
    record = fr.step_simulate(ctx)
    assert record.ok and record.details["events_delivered"] == 10 and ctx.state()["manifest"].endswith("s1.json")
    assert "--extra-field-pct" in seen["argv"] and seen["argv"][seen["argv"].index("--duration") + 1] == "300" and seen["timeout"] == 420
    assert "--warmup-seconds" not in seen["argv"]


def test_simulate_fails_when_events_were_not_delivered_or_no_manifest_exists(tmp_path):
    ctx = make_ctx(tmp_path)
    ctx.save_state(started_at=stamp(NOW))
    ctx.runner = lambda argv, cwd=None, timeout=None: (5, "ERROR [E-DEP-001] Kafka is unreachable")
    none = fr.step_simulate(ctx)
    assert none.status == FAIL and "no manifest" in none.summary and none.output_tail[-1].startswith("ERROR")
    path = manifest_file(tmp_path, started=NOW)
    data = json.loads(path.read_text(encoding="utf-8"))
    data["events_not_delivered"] = 4
    path.write_text(json.dumps(data), encoding="utf-8")
    assert fr.step_simulate(ctx).status == FAIL


def test_reconcile_lake_uses_the_same_rule_as_reconcile_run(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    ctx = make_ctx(tmp_path)
    ctx.save_state(manifest=str(manifest_file(tmp_path)))
    stamp_in = NOW + timedelta(minutes=1)

    def write(layer, partition, **cols):
        folder = ctx.lake / layer / "sensor_events" / partition
        folder.mkdir(parents=True)
        pq.write_table(pa.table(cols), folder / "p.parquet")
    write("dlq", "received_date=2026-12-06", reason_code=["OUT_OF_RANGE"] * 2, received_ts=[stamp_in] * 2)
    write("clean", "event_date=2026-12-06", event_id=list("abcd"), ingest_ts=[stamp_in] * 4)
    write("late", "event_date=2026-12-06", event_id=["e"], ingest_ts=[stamp_in])
    payload = json.dumps({"event_id": "a", "device_id": "d", "site_id": "S", "sensor_type": "co2", "value": 1, "unit": "ppm", "event_ts": "t"})
    write("raw", "ingest_date=2026-12-06", raw_payload=[payload, json.dumps({**json.loads(payload), "firmware": "sim-1.0"})], ingest_ts=[stamp_in] * 2)
    record = fr.step_reconcile_lake(ctx)
    assert record.ok, record.summary
    assert any(r["check"] == "extra fields dropped" and r["ok"] for r in record.details["rows"])


def test_reconcile_sql_compares_facts_late_rows_and_dead_letters(tmp_path):
    ctx = make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("is_late = 1", (1,)), ("dlq_event", (2,)), ("fact_sensor_reading", (5,))]))
    ctx.save_state(manifest=str(manifest_file(tmp_path)))
    assert fr.step_reconcile_sql(ctx).ok
    ctx.connect = lambda: FakeConn(rules=[("is_late = 1", (1,)), ("dlq_event", (0,)), ("fact_sensor_reading", (5,))])
    record = fr.step_reconcile_sql(ctx)
    assert record.status == FAIL and "dead letters" in record.summary


def test_kpis_step_measures_from_sql_and_marks_what_has_no_data(tmp_path):
    rules = [("ORDER BY metric_value", (900,)), ("PERCENTILE_CONT(0.5)", (1.5,)), ("PERCENTILE_CONT(0.95)", (3.0,)), ("LAG(served_ts)", (2.0,)),
             ("consumer_lag_ms", (800,)), ("consumer_lag_messages", (120,)), ("is_late = 1", (4,)),
             ("last_corrected_at", (3,)), ("COUNT(*) FROM dw.fact_sensor_reading", (145_000,))]
    conn = FakeConn(rules=rules)
    ctx = make_ctx(tmp_path, connect=lambda: conn)
    ctx.save_state(started_at=stamp(NOW - timedelta(minutes=7)), window_start=stamp(NOW - timedelta(minutes=6)), run_seconds=300, rate=500.0)
    conn.rules.append(("FROM ops.health_check", [("kafka", 30, 30), ("sql_server", 30, 30), ("streaming_job", 30, 29)]))
    # uptime rows are read with fetchall, the single values with fetchone
    record = fr.step_kpis(ctx)
    measured = record.details["measured"]
    assert measured["lag_median_s"] == 0.9 and measured["latency_p50"] == 1.5 and measured["latency_p95"] == 3.0 and measured["lag_max_s"] == 0.8
    assert measured["achieved_rate"] == 483.3 and measured["uptime"]["streaming_job"] == 96.67
    results = {k["kpi"]: k["result"] for k in record.details["kpis"]}
    assert results["Uptime streaming_job (checks that passed)"] == "NOT met" and record.status == FAIL
    assert results["Throughput (events served per second)"] == "met"


def test_a_step_after_a_failed_start_is_recorded_as_skipped_and_the_report_says_failed(tmp_path):
    ctx = make_ctx(tmp_path)
    fr.write_json(ctx.step_path("preflight"), StepRecord("preflight", "Services are up", FAIL, stamp(NOW), stamp(NOW), 1.0, "not ready: Kafka topic").to_dict())
    record = fr.run_step(ctx, "simulate")
    assert record.status == SKIPPED and "preflight failed" in record.summary
    path, ok = fr.write_report(ctx)
    text = path.read_text(encoding="utf-8")
    assert ok is False and "FAILED or incomplete" in text and "Not run:" in text and "Problem in step: Services are up" in text
    assert json.loads((ctx.run_dir / "report.json").read_text(encoding="utf-8"))["result"] == "failed"


def test_a_complete_passing_run_gives_a_report_with_the_workflow_the_tables_and_the_kpis(tmp_path):
    ctx = make_ctx(tmp_path)
    ctx.save_state(started_at=stamp(NOW), duration=300, rate=500.0, extra_field_pct=1.0)
    for name in fr.STEPS:
        details = {}
        if name == "simulate":
            details = {"events_queued": 10, "events_delivered": 10, "delivered_by_kind": {"normal": 8, "late": 2}}
        if name == "reconcile_lake":
            details = {"rows": [{"check": "DLQ total", "expected": 2, "actual": 2, "ok": True}]}
        if name == "batch_jobs":
            details = {"jobs": [{"job": "run_dq", "status": OK, "seconds": 3.0, "outcome": "PASS"}]}
        if name == "kpis":
            details = {"kpis": [{"kpi": "Latency 95th percentile", "target": "at most 10 s", "measured": "3 s", "result": "met"}]}
        fr.write_json(ctx.step_path(name), StepRecord(name, name.title(), OK, stamp(NOW), stamp(NOW), 1.5, f"{name} fine", details).to_dict())
    path, ok = fr.write_report(ctx)
    text = path.read_text(encoding="utf-8")
    assert ok and "**PASSED**" in text
    for needed in ("The real-life workflow this run exercised", "Kafka", "What was sent", "Lake against the manifest", "Batch jobs", "KPIs for the run window", "not a pass"):
        assert needed in text, needed
    assert "Problem in step" not in text


def test_the_full_run_script_validates_its_arguments():
    sys.path.insert(0, str(ROOT / "scripts"))
    import importlib
    full_run_script = importlib.import_module("full_run")
    assert full_run_script.parse_args([]).duration == 300 and full_run_script.parse_args([]).rate == 500
    for bad in (["--duration", "5"], ["--rate", "0"], ["--step", "simulate"], ["--report-only"], ["--step", "nope", "--run-id", "x"]):
        with pytest.raises(SystemExit):
            full_run_script.parse_args(bad)
    assert full_run_script.parse_args(["--step", "kpis", "--run-id", "x"]).step == "kpis"


# ---- lag grace, preflight readiness, Outcome column and Spark settings for the batch jobs (decision D52)
def test_preflight_waits_for_a_recent_commit_and_then_says_the_job_is_still_starting(tmp_path):
    slept = []
    ctx = make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("health_check", (5,))]), consumer_factory=Consumer, check_sql_ready=lambda c: None,
                   sleep=slept.append)
    write_heartbeat(ctx, commit_age=None)                    # a live job that has not committed anything while 200 messages wait
    record = fr.step_preflight(ctx)
    assert record.status == FAIL and record.summary == "the streaming job is still starting, try again in a minute"
    assert sum(slept) >= fr.READY_WAIT and [c["check"] for c in record.details["checks"] if not c["ok"]] == ["Streaming job has committed a batch"]
    # the commit shows up while it waits: the run goes on
    state = {"n": 0}

    def sleep(_s):
        state["n"] += 1
        if state["n"] == 3:
            write_commit(ctx, 1)
    ctx.sleep = sleep
    again = fr.step_preflight(ctx)
    assert again.status == OK and "waited 6 s" in again.details["checks"][-1]["detail"]


def test_preflight_accepts_an_old_commit_only_when_nothing_waits_in_kafka(tmp_path):
    ctx = make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("health_check", (5,))]), consumer_factory=Consumer, check_sql_ready=lambda c: None)
    write_heartbeat(ctx, commit_age=600)                      # idle job: no new data, no new commit; committed offsets 100 = Kafka end 100
    record = fr.step_preflight(ctx)
    assert record.status == OK and "caught up" in record.details["checks"][-1]["detail"]
    (ctx.lake / "_checkpoints" / "serve_facts" / "offsets" / "7").write_text('v1\n{}\n{"iot.sensor.raw":{"0":40,"1":100}}\n', encoding="utf-8")
    ctx.ready_wait = 4
    behind = fr.step_preflight(ctx)
    assert behind.status == FAIL and "60 messages waiting" in behind.details["checks"][-1]["detail"]


def test_the_lag_kpi_is_judged_after_the_start_up_grace_and_the_startup_readings_are_reported_apart(tmp_path):
    seen = []

    class Conn(FakeConn):
        pass
    rules = [("ORDER BY metric_value", (900,)), ("PERCENTILE_CONT(0.5)", (1.5,)), ("PERCENTILE_CONT(0.95)", (3.0,)), ("LAG(served_ts)", (2.0,)),
             ("consumer_lag_ms", (3240,)), ("consumer_lag_messages", (700,)), ("is_late = 1", (4,)), ("last_corrected_at", (3,)),
             ("COUNT(*) FROM dw.fact_sensor_reading", (145_000,))]
    conn = FakeConn(rules=rules)
    ctx = make_ctx(tmp_path, connect=lambda: conn)
    ctx.save_state(started_at=stamp(NOW), run_seconds=300, rate=500.0)
    manifest = manifest_file(tmp_path, started=NOW + timedelta(seconds=4))
    ctx.save_state(manifest=str(manifest))
    conn.rules.append(("FROM ops.health_check", [("kafka", 30, 30), ("sql_server", 30, 30), ("streaming_job", 30, 30)]))
    ctx.clock = lambda: NOW + timedelta(seconds=400)
    record = fr.step_kpis(ctx)
    lag_queries = [(q, params) for q, params in conn.calls if "consumer_lag_ms" in q and "MAX" in q]
    (judged_q, judged), (startup_q, startup) = lag_queries
    assert "metric_ts >" in judged_q and "metric_ts >=" in startup_q
    grace_end = fr._naive(NOW + timedelta(seconds=4 + 15))     # 15 s after the simulator's first event, not after the baseline
    assert judged[0] == grace_end and startup[1] == grace_end and startup[0] == fr._naive(NOW)
    m = record.details["measured"]
    assert m["lag_grace_s"] == 15 and m["lag_max_s"] == 3.24 and m["lag_startup_s"] == 3.24 and m["lag_median_s"] == 0.9
    assert any(k["kpi"] == "Consumer lag (oldest waiting message, highest after the first 15 s)" for k in record.details["kpis"])
    fr.write_json(ctx.step_path("kpis"), record.to_dict())
    text = fr.build_report(ctx)[0]
    assert "Consumer lag in the first 15 s (startup, not judged): 3.24 s (700 messages)" in text


def test_the_grace_period_is_configurable_and_a_missing_startup_reading_is_said(tmp_path):
    import importlib, sys
    sys.path.insert(0, str(ROOT / "scripts"))
    script = importlib.import_module("full_run")
    assert script.parse_args([]).lag_grace_seconds == 15 and script.parse_args(["--lag-grace-seconds", "0"]).lag_grace_seconds == 0
    with pytest.raises(SystemExit):
        script.parse_args(["--lag-grace-seconds", "-1"])
    dag = (ROOT / "src" / "airflow" / "dags" / "iot_full_run.py").read_text(encoding="utf-8")
    assert "--lag-grace-seconds {{ params.lag_grace_seconds }}" in dag
    rows = fr.kpi_rows({"rate": 500, "lag_grace_s": 5, "lag_max_s": 1.0})
    assert any("highest after the first 5 s" in r["kpi"] for r in rows)


def test_the_outcome_is_the_last_log_line_never_a_spark_progress_bar():
    output = "Backfill done: 10 events\n[Stage 3:>                  (16 + 16) / 200]\n[Stage 4:=====>  (30 + 2) / 200]\n"
    assert batch_log.summarize(output, 0) == "Backfill done: 10 events"
    assert batch_log.summarize("[Stage 1:>  (0 + 2) / 4]\n", 0) == "no output"
    mixed = "Lake and SQL Server match.\n26/12/06 20:30:01 WARN Utils: Service 'SparkUI' could not bind on port 4040.\n2026-12-06 20:30:02 INFO job finished\nWARNING: stray\n"
    assert batch_log.summarize(mixed, 0) == "2026-12-06 20:30:02 INFO job finished"
    assert batch_log.summarize("26/12/06 WARN something\n", 1) == "26/12/06 WARN something"


def test_a_job_s_output_keeps_its_order_so_the_last_line_is_the_last_thing_it_printed(tmp_path):
    body = "import sys\nprint('first'); sys.stdout.flush()\nprint('WARN in the middle', file=sys.stderr); sys.stderr.flush()\nprint('last line')"
    record, code = batch_log.run_job("job", script(tmp_path, body), report_root=tmp_path)
    assert code == 0 and record.output_tail == ["first", "WARN in the middle", "last line"] and record.summary == "last line"


def test_the_batch_jobs_use_the_same_spark_settings_as_the_streaming_job(monkeypatch):
    for name in ("gold_backfill.py", "compute_metrics.py"):
        source = (ROOT / "scripts" / name).read_text(encoding="utf-8")
        assert "from src.streaming.spark_settings import configure" in source and "configure(SparkSession.builder" in source, name
        assert "SparkSession.builder.master" in source and "200" not in source


def test_nothing_in_the_build_or_the_scripts_deletes_the_checkpoint_folder():
    """D52: a batch counter that starts again at 0 comes from a manual removal, never from a build or a start-up."""
    removers = re.compile(r"rmtree|os\.remove|\.unlink\(|\brm\s+-|shutil\.move|rename\(")
    files = [*(ROOT / "src").rglob("*.py"), *(ROOT / "scripts").glob("*"), ROOT / "docker-compose.yml", ROOT / "docker-compose.test.yml", *ROOT.glob("Dockerfile*"),
             *((ROOT / "docker").rglob("*") if (ROOT / "docker").is_dir() else [])]
    for path in files:
        if not path.is_file() or path.suffix in (".pyc", ".jar"):
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8", errors="ignore").splitlines(), 1):
            if removers.search(line) and "_checkpoints" in line:
                raise AssertionError(f"{path}:{number} removes the checkpoint folder: {line.strip()}")


# ---- drain in dependency order, preflight messages, fresh-start log (decision D53)
RAW, DLQ = "iot.sensor.raw", "iot.sensor.dlq"


class Kafka:
    """Topic offsets that tests can move: {topic: {partition: [oldest, newest]}}; `reads` lists the topics asked for, in order."""
    def __init__(self, topics):
        self.topics, self.reads = topics, []

    def factory(self):
        kafka = self

        class C:
            def list_topics(self, topic, timeout=5):
                kafka.reads.append(topic)
                parts = {p: 1 for p in kafka.topics[topic]}
                return type("M", (), {"topics": {topic: type("T", (), {"partitions": parts})()}})()

            def get_watermark_offsets(self, tp, timeout=5):
                return tuple(kafka.topics[tp.topic][tp.partition])

            def close(self):
                pass
        return C()


def commit_query(ctx, query, topic, offsets, batch=3, age=60):
    """A committed batch of a query whose end offsets are {partition: next offset}."""
    import os
    folder = ctx.lake / "_checkpoints" / query
    for part in ("commits", "offsets"):
        (folder / part).mkdir(parents=True, exist_ok=True)
    (folder / "offsets" / str(batch)).write_text("v1\n{}\n" + json.dumps({topic: {str(p): o for p, o in offsets.items()}}) + "\n", encoding="utf-8")
    commit = folder / "commits" / str(batch)
    commit.write_text("v1\n{}\n", encoding="utf-8")
    os.utime(commit, (NOW.timestamp() - age,) * 2)


def drain_ctx(tmp_path, kafka, caught_up=True, **overrides):
    ctx = make_ctx(tmp_path, consumer_factory=kafka.factory, **overrides)
    if caught_up:
        for q in fr.RAW_PATH:
            commit_query(ctx, q, RAW, {p: hi for p, (lo, hi) in kafka.topics[RAW].items()})
        for q in fr.DLQ_PATH:
            if sum(hi - lo for lo, hi in kafka.topics[DLQ].values()):
                commit_query(ctx, q, DLQ, {p: hi for p, (lo, hi) in kafka.topics[DLQ].items()})
    return ctx


def test_drain_passes_when_every_query_is_caught_up_and_reports_a_time_per_path(tmp_path):
    kafka = Kafka({RAW: {0: [0, 100], 1: [0, 50]}, DLQ: {0: [0, 10]}})
    record = fr.step_drain(drain_ctx(tmp_path, kafka))
    assert record.ok and record.summary == "drain: raw path caught up in 0.0 s; dlq path caught up in 0.0 s (after reject)"
    assert record.details["raw_path_seconds"] == 0.0 and set(record.details["queries"]) == set(fr.RAW_PATH + fr.DLQ_PATH)


def test_drain_waits_while_the_dlq_path_is_still_behind_after_reject_is_done(tmp_path):
    kafka = Kafka({RAW: {0: [0, 100]}, DLQ: {0: [0, 10]}})
    ctx = drain_ctx(tmp_path, kafka)
    for q in fr.DLQ_PATH:
        commit_query(ctx, q, DLQ, {0: 4}, batch=9)                # the dlq queries have read 4 of 10
    sleeps = []

    def sleep(_s):
        sleeps.append(1)
        if len(sleeps) == 3:
            for q in fr.DLQ_PATH:
                commit_query(ctx, q, DLQ, {0: 10}, batch=10)
    ctx.sleep = sleep
    record = fr.step_drain(ctx)
    assert record.ok and len(sleeps) == 3
    assert record.details["raw_path_seconds"] == 0.0 and record.details["dlq_path_seconds"] == 6.0
    assert "caught up in 6.0 s (after reject)" in record.summary


def test_the_dlq_end_offsets_are_read_only_after_reject_has_caught_up_and_growth_is_handled(tmp_path):
    kafka = Kafka({RAW: {0: [0, 100]}, DLQ: {0: [0, 10]}})
    ctx = drain_ctx(tmp_path, kafka)
    commit_query(ctx, "reject", RAW, {0: 90}, batch=5)           # reject is behind: 10 raw messages still to turn into dead letters
    seen, sleeps = {}, []

    def sleep(_s):
        sleeps.append(1)
        if len(sleeps) == 2:                                    # reject finishes and writes 15 more dead letters
            seen["reads_before"] = list(kafka.reads)
            kafka.topics[DLQ][0][1] = 25
            commit_query(ctx, "reject", RAW, {0: 100}, batch=6)
        if len(sleeps) == 4:
            for q in fr.DLQ_PATH:
                commit_query(ctx, q, DLQ, {0: 25}, batch=7)
    ctx.sleep = sleep
    record = fr.step_drain(ctx)
    assert DLQ not in seen["reads_before"] and set(seen["reads_before"]) == {RAW}
    assert record.ok and len(sleeps) == 4 and record.details["raw_path_seconds"] == 4.0 and record.details["dlq_path_seconds"] == 8.0


def test_drain_times_out_with_a_coded_error_naming_every_query_still_behind(tmp_path):
    kafka = Kafka({RAW: {0: [0, 100], 1: [0, 50]}, DLQ: {0: [0, 10]}})
    ctx = drain_ctx(tmp_path, kafka)
    commit_query(ctx, "serve_facts", RAW, {0: 60, 1: 50}, batch=8)       # 40 behind
    commit_query(ctx, "serve_dlq", DLQ, {0: 7}, batch=8)                 # 3 behind
    record = fr.step_drain(ctx, timeout=6)
    assert record.status == FAIL and record.summary.startswith("E-RUN-003: the streaming job did not catch up in 6 s")
    assert "serve_facts 40 messages behind on iot.sensor.raw" in record.summary and "serve_dlq 3 messages behind on iot.sensor.dlq" in record.summary
    assert record.details["code"] == "E-RUN-003" and {b["query"] for b in record.details["behind"]} == {"serve_facts", "serve_dlq"}
    assert "partial drain" in record.summary


def test_drain_names_the_dlq_queries_as_not_checked_when_reject_never_catches_up(tmp_path):
    kafka = Kafka({RAW: {0: [0, 100]}, DLQ: {0: [0, 10]}})
    ctx = drain_ctx(tmp_path, kafka)
    commit_query(ctx, "reject", RAW, {0: 80}, batch=9)
    record = fr.step_drain(ctx, timeout=4)
    assert record.status == FAIL and "reject 20 messages behind on iot.sensor.raw" in record.summary
    assert "dlq not checked, reject is still behind" in record.summary and "serve_dlq not checked, reject is still behind" in record.summary
    assert DLQ not in kafka.reads                                # stale end offsets are never read


def test_a_query_without_a_checkpoint_is_not_caught_up_unless_its_topic_is_empty(tmp_path):
    import shutil
    kafka = Kafka({RAW: {0: [0, 100], 1: [0, 50]}, DLQ: {0: [0, 0]}})
    ctx = drain_ctx(tmp_path, kafka)
    shutil.rmtree(ctx.lake / "_checkpoints" / "clean")
    record = fr.step_drain(ctx, timeout=4)
    assert record.status == FAIL and "clean 150 messages behind on iot.sensor.raw" in record.summary
    kafka.topics[RAW] = {0: [0, 0]}                              # nothing was ever sent: nothing to commit, so nothing is behind
    shutil.rmtree(ctx.lake / "_checkpoints")
    assert fr.step_drain(ctx).ok


def test_the_drain_queries_are_the_queries_the_pipeline_starts():
    from src.streaming.pipeline import expected_queries
    assert set(fr.RAW_PATH + fr.DLQ_PATH) == set(expected_queries(True)) and fr.DRAIN_TIMEOUT == 120


def test_preflight_reports_the_backlog_every_10_s_and_names_the_first_batch(tmp_path):
    said = []
    kafka = Kafka({RAW: {0: [0, 100], 1: [0, 100]}})
    ctx = make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("health_check", (5,))]), consumer_factory=kafka.factory,
                   check_sql_ready=lambda c: None, ready_wait=25, say=said.append)
    write_heartbeat(ctx, commit_age=None)
    record = fr.step_preflight(ctx)
    assert record.status == FAIL and record.summary == "the streaming job is still starting, try again in a minute"
    assert said == ["streaming job catching up: 200 messages left"] * 3          # at 0, 10 and 20 s of a 25 s wait
    detail = record.details["checks"][-1]["detail"]
    assert detail.startswith("first batch still running (a first start on fresh checkpoints re-reads the whole topic)")
    assert "no batch committed yet" not in detail and "waited 26 s" in detail


def test_preflight_reports_the_messages_left_when_batches_were_committed_but_it_is_behind(tmp_path):
    said = []
    kafka = Kafka({RAW: {0: [0, 100], 1: [0, 100]}})
    ctx = make_ctx(tmp_path, connect=lambda: FakeConn(rules=[("health_check", (5,))]), consumer_factory=kafka.factory,
                   check_sql_ready=lambda c: None, ready_wait=4, say=said.append)
    write_heartbeat(ctx, commit_age=600)
    commit_query(ctx, "serve_facts", RAW, {0: 40, 1: 100}, batch=8, age=600)
    record = fr.step_preflight(ctx)
    assert said == ["streaming job catching up: 60 messages left"] and "60 messages waiting, last commit 600 s ago" in record.details["checks"][-1]["detail"]


def test_the_ready_wait_is_a_dag_parameter_validated_and_shown_in_the_report(tmp_path, monkeypatch):
    import importlib
    sys.path.insert(0, str(ROOT / "scripts"))
    script = importlib.import_module("full_run")
    assert script.parse_args([]).ready_wait_seconds == 120 and script.parse_args(["--ready-wait-seconds", "45"]).ready_wait_seconds == 45
    for bad in (["--ready-wait-seconds", "0"], ["--ready-wait-seconds", "-5"], ["--ready-wait-seconds", "1.5"], ["--ready-wait-seconds", "abc"]):
        with pytest.raises(SystemExit):
            script.parse_args(bad)
    monkeypatch.setenv("FULL_RUN_READY_WAIT_SECONDS", "90")
    assert script.parse_args([]).ready_wait_seconds == 90
    dag = (ROOT / "src" / "airflow" / "dags" / "iot_full_run.py").read_text(encoding="utf-8")
    assert '"ready_wait_seconds": Param(120, type="integer", minimum=1' in dag and "--ready-wait-seconds {{ params.ready_wait_seconds }}" in dag
    ctx = make_ctx(tmp_path, ready_wait=45)
    ctx.save_state(started_at=stamp(NOW), duration=300, rate=500.0, extra_field_pct=1.0, ready_wait=45)
    text, data = fr.build_report(ctx)
    assert "Preflight waits up to 45 s for the streaming job to be ready." in text and data["ready_wait_seconds"] == 45


def fake_range_consumer(ranges):
    class C:
        def list_topics(self, topic, timeout=5):
            return type("M", (), {"topics": {topic: type("T", (), {"partitions": {p: 1 for p in ranges}})()}})()

        def get_watermark_offsets(self, tp, timeout=5):
            return ranges[tp.partition]

        def close(self):
            pass
    return C


def test_a_fresh_start_logs_how_many_messages_will_be_read_from_the_beginning_of_the_topic(tmp_path, caplog):
    import logging
    from src.streaming import fresh_start
    caplog.set_level(logging.INFO)
    count = fresh_start.log_fresh_start(tmp_path / "lake", "kafka:9092", RAW, "earliest", fake_range_consumer({0: (10, 110), 1: (50, 60)}))
    assert count == 110                       # (110 - 10) + (60 - 50): the oldest offset is used, not 0, because retention deletes old messages
    assert "no checkpoint found: reading iot.sensor.raw from the beginning (110 messages)" in caplog.text
    assert caplog.text.count("no checkpoint found") == 1


def test_no_fresh_start_line_when_a_checkpoint_exists_and_a_broken_count_never_stops_the_job(tmp_path, caplog):
    import logging
    from src.streaming import fresh_start
    caplog.set_level(logging.INFO)
    lake = tmp_path / "lake"
    (lake / "_checkpoints" / "serve_facts" / "offsets").mkdir(parents=True)
    assert not fresh_start.has_checkpoint(lake)                 # an empty folder is not a checkpoint
    (lake / "_checkpoints" / "serve_facts" / "offsets" / "0").write_text("v1\n", encoding="utf-8")
    assert fresh_start.has_checkpoint(lake)
    assert fresh_start.log_fresh_start(lake, "kafka:9092", RAW, "earliest", fake_range_consumer({0: (0, 5)})) is None
    assert "no checkpoint" not in caplog.text

    def broken():
        raise RuntimeError("no broker")
    assert fresh_start.log_fresh_start(tmp_path / "other", "kafka:9092", RAW, "earliest", broken) is None
    assert "no checkpoint found: reading iot.sensor.raw from the beginning (message count not available: RuntimeError)" in caplog.text
    source = (ROOT / "src" / "streaming" / "pipeline.py").read_text(encoding="utf-8")
    assert source.index("log_fresh_start(lake, bootstrap, raw_topic, starting)") < source.index("configure(SparkSession.builder")
