"""The automated end-to-end run and its report (decision D50).

One run does what the team does by hand in D42, in order, and records every step:

    preflight    the services the run needs are up (SQL Server, Kafka, streaming job heartbeat, monitor)
    baseline     the start time and the counts before the run
    simulate     the simulator sends events for RUN seconds (default 300) at RATE events/s, with damaged events
    drain        wait until the streaming job has served everything that was sent
    reconcile_lake   the manifest against the lake (DLQ by reason, late, valid unique, extra fields)
    reconcile_sql    the manifest against SQL Server (facts, dead letters, late rows)
    batch_jobs   gold_backfill, compute_metrics and run_dq, each recorded like an Airflow batch job
    kpis         freshness, throughput, latency, rejected share, consumer lag, uptime for the run window
    report       report.md and report.json for the capstone discussion

Each step is a function that takes the run context and returns a StepRecord. The Airflow DAG iot_full_run runs one
step per task; scripts/full_run.py runs them all in one go. The state between steps is in the run folder.
"""
import json
import time
from collections import namedtuple
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.orchestration.records import (
    FAIL, OK, SKIPPED, StepRecord, clean, parse_stamp, run_command, safe_name, stamp, timed_step, utc_now, write_json,
)

STEPS = ("preflight", "baseline", "simulate", "drain", "reconcile_lake", "reconcile_sql", "batch_jobs", "kpis")
DEFAULT_DURATION = 300
DEFAULT_RATE = 500.0
DEFAULT_LAG_GRACE = 15.0
READY_COMMIT_AGE = 10.0
READY_WAIT = 120
READY_POLL = 2.0
DEFAULT_EXTRA_FIELD_PCT = 1.0
WINDOW_SLACK = timedelta(seconds=60)
DRAIN_TIMEOUT = 120
REPORT_BACKLOG_EVERY = 10.0
DRAIN_ERROR = "E-RUN-003"
RAW_PATH = ("raw", "clean", "late", "reject", "serve_facts")   # read iot.sensor.raw
DLQ_PATH = ("dlq", "serve_dlq")                                 # read iot.sensor.dlq, which reject writes
# Planning KPIs (the same values as grafana/build_dashboard.py) plus the run's own throughput target.
KPI_FRESHNESS_S, KPI_LATENCY_P50_S, KPI_LATENCY_P95_S, KPI_LAG_S, KPI_UPTIME_PCT, KPI_THROUGHPUT_SHARE = 15.0, 5.0, 10.0, 5.0, 99.0, 0.95

WORKFLOW = (
    ("1", "Devices send readings", "Simulator (500 devices, 5 sites, 4 sensor types)", "Kafka topic iot.sensor.raw"),
    ("2", "Kafka keeps every message", "Kafka (KRaft), append-time timestamps", "raw topic and dead-letter topic"),
    ("3", "Spark validates, checks lateness, removes duplicates", "Spark Structured Streaming (15 ordered checks)", "lake: raw, clean, late, dlq"),
    ("4", "Valid events are written to SQL Server", "pyodbc writer, one transaction per micro-batch, idempotent", "dw.fact_sensor_reading, aggregates, ops.dlq_event"),
    ("5", "The monitor measures lag and uptime", "monitor service, heartbeat file", "ops.pipeline_metric, ops.health_check"),
    ("6", "Batch jobs repair and check", "gold_backfill, compute_metrics, run_dq (Airflow jobs)", "ops.pipeline_metric, ops.dq_result, ops.batch_job_run"),
    ("7", "Grafana shows the result", "Grafana dashboard", "freshness, throughput, latency, rejects, lag, uptime"),
)


@dataclass
class RunContext:
    run_id: str
    run_dir: Path
    lake: Path
    sim_dir: Path
    topic: str
    scripts_dir: Path
    project_root: Path
    duration: int = DEFAULT_DURATION
    rate: float = DEFAULT_RATE
    lag_grace: float = DEFAULT_LAG_GRACE
    ready_wait: float = READY_WAIT
    dlq_topic: str = "iot.sensor.dlq"
    say: object = field(default=lambda text: print(text, flush=True))
    extra_field_pct: float = DEFAULT_EXTRA_FIELD_PCT
    seed: int = None
    stale_after: float = 25.0
    # Injected so the steps can be tested without Docker: all have working defaults in scripts/full_run.py.
    connect: object = None            # () -> pyodbc-like connection
    consumer_factory: object = None   # () -> Kafka consumer
    runner: object = field(default=run_command)
    clock: object = field(default=utc_now)
    sleep: object = field(default=time.sleep)
    check_sql_ready: object = None    # (connect_fn) -> None, raises on a missing table

    @property
    def state_path(self):
        return self.run_dir / "state.json"

    def state(self):
        try:
            return json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    def save_state(self, **values):
        data = {**self.state(), **values}
        write_json(self.state_path, data)
        return data

    def step_path(self, name):
        return self.run_dir / "steps" / f"{STEPS.index(name) + 1:02d}-{name}.json" if name in STEPS else self.run_dir / "steps" / f"{name}.json"


def new_run_id(clock=utc_now):
    return clock().strftime("%Y%m%d-%H%M%S")


def make_context(run_id, report_root, **kwargs):
    run_dir = Path(report_root) / "full" / safe_name(run_id)
    return RunContext(run_id=run_id, run_dir=run_dir, **kwargs)


def _sql(ctx, query, params=()):
    conn = ctx.connect()
    try:
        row = conn.cursor().execute(query, *params).fetchone()
        return row
    finally:
        conn.close()


def _naive(moment):
    return moment.astimezone(timezone.utc).replace(tzinfo=None)


# ---- steps -------------------------------------------------------------------------------------------------------

QueryState = namedtuple("QueryState", "query topic has_checkpoint waiting caught_up age batch")


def _last_commit(ctx, query):
    """(batch id, age in seconds) of the newest committed batch of a query, from its checkpoint; (None, None) when there is none."""
    from src.monitoring.health import _batch_ids
    folder = ctx.lake / "_checkpoints" / query / "commits"
    ids = _batch_ids(folder)
    if not ids:
        return None, None
    try:
        return ids[-1], ctx.clock().timestamp() - (folder / str(ids[-1])).stat().st_mtime
    except OSError:
        return ids[-1], None


def _topic_offsets(ctx, topic):
    """{partition: (oldest, newest)} read from Kafka now."""
    from src.monitoring.health import offset_range
    consumer = ctx.consumer_factory()
    try:
        return offset_range(consumer, topic)
    finally:
        try:
            consumer.close()
        except Exception:  # noqa: BLE001
            pass


def _query_state(ctx, query, topic, offsets):
    """Is a streaming query caught up with a topic? Caught up = its committed offsets equal the topic's end offsets on every partition.

    A query with no checkpoint yet is not caught up (it has read nothing), unless the topic holds no message at all: a stream
    with nothing to read writes no checkpoint. `waiting` is the number of messages it still has to read.
    """
    from src.monitoring.health import latest_committed_offsets
    committed = latest_committed_offsets(ctx.lake / "_checkpoints" / query, topic)
    batch, age = _last_commit(ctx, query)
    if not committed:
        total = sum(high - low for low, high in offsets.values())
        return QueryState(query, topic, False, total, total == 0, age, batch)
    waiting = sum(max(0, high - committed.get(p, low)) for p, (low, high) in offsets.items())
    return QueryState(query, topic, True, waiting, waiting == 0, age, batch)


def _query_ready(ctx, query, topic):
    """(ready, detail, waiting): has the query committed a batch in the last READY_COMMIT_AGE seconds (from its checkpoint commits)?

    A stream with nothing to read writes no commit files, so an idle but caught-up query also counts as ready: nothing waits
    in Kafka and a commit exists (or the topic is empty).
    """
    batch, age = _last_commit(ctx, query)
    if age is not None and age <= READY_COMMIT_AGE:
        return True, f"batch {batch} committed {max(age, 0):.0f} s ago", 0
    state = _query_state(ctx, query, topic, _topic_offsets(ctx, topic))
    if not state.has_checkpoint:
        if state.caught_up:
            return True, "the topic is empty and the job has nothing to commit", 0
        return False, "first batch still running (a first start on fresh checkpoints re-reads the whole topic)", state.waiting
    when = f", last commit {age:.0f} s ago" if age is not None else ""
    if state.caught_up:
        return True, "caught up (nothing waiting" + when + ")", 0
    return False, f"{state.waiting} messages waiting{when}", state.waiting


def step_preflight(ctx):
    from src.monitoring.health import end_offsets
    from src.streaming.liveness import heartbeat_path, heartbeat_status

    def body():
        checks = []
        try:
            ctx.check_sql_ready(ctx.connect)
            checks.append(("SQL Server and tables", True, "login works, every required table exists"))
        except Exception as exc:  # noqa: BLE001
            checks.append(("SQL Server and tables", False, clean(str(exc))[:200]))
        consumer = None
        try:
            consumer = ctx.consumer_factory()
            ends = end_offsets(consumer, ctx.topic)
            checks.append(("Kafka topic", True, f"{ctx.topic}: {len(ends)} partitions readable"))
        except Exception as exc:  # noqa: BLE001
            checks.append(("Kafka topic", False, f"{type(exc).__name__}: cannot read {ctx.topic}"))
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:  # noqa: BLE001
                    pass
        alive, detail = heartbeat_status(heartbeat_path(ctx.lake), ctx.clock(), ctx.stale_after)
        checks.append(("Streaming job heartbeat", alive, detail))
        try:
            row = _sql(ctx, "SELECT DATEDIFF(second, MAX(checked_at), SYSUTCDATETIME()) FROM ops.health_check")
            age = None if row is None or row[0] is None else int(row[0])
            fresh = age is not None and age <= 60
            checks.append(("Monitor", fresh, "last health check %s s ago" % age if age is not None else "no health check has been written"))
        except Exception as exc:  # noqa: BLE001
            checks.append(("Monitor", False, f"{type(exc).__name__}: cannot read ops.health_check"))
        failed = [name for name, ok, _ in checks if not ok]
        starting = False
        if not failed:
            waited, reported = 0.0, None
            while True:
                try:
                    ready, detail, left = _query_ready(ctx, "serve_facts", ctx.topic)
                except Exception as exc:  # noqa: BLE001
                    ready, detail, left = False, f"{type(exc).__name__}: cannot read the streaming job's commits", None
                if ready or waited >= ctx.ready_wait:
                    break
                if left is not None and (reported is None or waited - reported >= REPORT_BACKLOG_EVERY):
                    ctx.say(f"streaming job catching up: {left} messages left")
                    reported = waited
                ctx.sleep(READY_POLL)
                waited += READY_POLL
            checks.append(("Streaming job has committed a batch", ready, detail + (f" (waited {waited:.0f} s)" if waited else "")))
            starting = not ready
            failed = [] if ready else ["Streaming job has committed a batch"]
        if starting:
            summary = "the streaming job is still starting, try again in a minute"
        else:
            summary = "all services are up" if not failed else (
                "not ready: " + ", ".join(failed) + ". Start them with: docker compose --profile pipeline up -d pipeline monitor")
        return not failed, summary, {"checks": [{"check": n, "ok": ok, "detail": d} for n, ok, d in checks]}, ""
    return timed_step("preflight", "Services are up", body, ctx.clock)


def _counts(ctx):
    facts = _sql(ctx, "SELECT COUNT(*) FROM dw.fact_sensor_reading")[0]
    dlq = _sql(ctx, "SELECT COUNT(*) FROM ops.dlq_event")[0]
    return int(facts), int(dlq)


def step_baseline(ctx):
    def body():
        t0 = ctx.clock()
        facts, dlq = _counts(ctx)
        ctx.save_state(started_at=stamp(t0), facts_before=facts, dlq_before=dlq, duration=ctx.duration, rate=ctx.rate,
                       lag_grace=ctx.lag_grace, ready_wait=ctx.ready_wait, extra_field_pct=ctx.extra_field_pct)
        return True, f"run window starts {stamp(t0)}; {facts} facts and {dlq} dead letters already in SQL Server", \
            {"facts_before": facts, "dlq_before": dlq}, ""
    return timed_step("baseline", "Start time and counts before the run", body, ctx.clock)


def _newest_manifest(sim_dir, since):
    best = None
    for path in Path(sim_dir).glob("*.json"):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if parse_stamp(data["started_at"]) >= since - timedelta(seconds=5) and (best is None or data["started_at"] > best[1]["started_at"]):
                best = (path, data)
        except (OSError, ValueError, KeyError):
            continue
    return best


def step_simulate(ctx):
    import sys

    def body():
        state = ctx.state()
        if "started_at" not in state:
            return False, "the baseline step has not run, so there is no start time", {}, ""
        since = parse_stamp(state["started_at"])
        argv = [sys.executable, "-m", "src.simulator.simulator", "--duration", str(ctx.duration), "--rate", str(ctx.rate),
                "--run-dir", str(ctx.sim_dir), "--extra-field-pct", str(ctx.extra_field_pct)]
        if ctx.seed is not None:
            argv += ["--seed", str(ctx.seed)]
        code, output = ctx.runner(argv, cwd=str(ctx.project_root), timeout=ctx.duration + 120)
        found = _newest_manifest(ctx.sim_dir, since)
        if found is None:
            return False, f"the simulator wrote no manifest (exit code {code})", {"exit_code": code}, output
        path, manifest = found
        ctx.save_state(manifest=str(path), run_seconds=ctx.duration)
        delivered, queued = manifest["events_delivered"], manifest["events_queued"]
        details = {"exit_code": code, "manifest": path.name, "events_queued": queued, "events_delivered": delivered,
                   "events_not_delivered": manifest["events_not_delivered"], "delivered_by_kind": manifest["delivered"],
                   "expected_after_pipeline": manifest["expected_after_pipeline"]}
        ok = code == 0 and manifest["events_not_delivered"] == 0
        return ok, f"{delivered} of {queued} events delivered to Kafka in {ctx.duration} s ({delivered / ctx.duration:.0f} per second)", details, output
    return timed_step("simulate", "Simulator sends events", body, ctx.clock)


def step_drain(ctx, timeout=DRAIN_TIMEOUT, interval=2.0):
    """Wait until every streaming query has caught up with its topic, in dependency order (D53).

    Stage 1 reads iot.sensor.raw: raw, clean, late, reject, serve_facts. Stage 2 reads iot.sensor.dlq, which `reject` writes
    to, so its end offsets are read only after reject has caught up (offsets read earlier are stale). One time limit covers both.
    """
    def body():
        began, waited = ctx.clock(), 0.0
        raw_time = dlq_time = None
        while True:
            elapsed = max(waited, (ctx.clock() - began).total_seconds())
            raw_offsets = _topic_offsets(ctx, ctx.topic)
            states = {q: _query_state(ctx, q, ctx.topic, raw_offsets) for q in RAW_PATH}
            raw_done = all(st.caught_up for st in states.values())
            raw_time = (elapsed if raw_time is None else raw_time) if raw_done else None
            dlq_states = {}
            if states["reject"].caught_up:
                dlq_offsets = _topic_offsets(ctx, ctx.dlq_topic)           # read only now: reject has written everything it will write
                dlq_states = {q: _query_state(ctx, q, ctx.dlq_topic, dlq_offsets) for q in DLQ_PATH}
            dlq_done = bool(dlq_states) and all(st.caught_up for st in dlq_states.values())
            dlq_time = (elapsed if dlq_time is None else dlq_time) if dlq_done and raw_done else None
            if raw_done and dlq_done:
                text = f"drain: raw path caught up in {raw_time:.1f} s; dlq path caught up in {dlq_time:.1f} s (after reject)"
                return True, text, {"raw_path_seconds": round(raw_time, 1), "dlq_path_seconds": round(dlq_time, 1),
                                    "queries": {q: st.waiting for q, st in {**states, **dlq_states}.items()}}, ""
            if elapsed >= timeout:
                behind = [{"query": q, "topic": st.topic, "waiting": st.waiting, "checkpoint": st.has_checkpoint}
                          for q, st in {**states, **dlq_states}.items() if not st.caught_up]
                behind += [{"query": q, "topic": ctx.dlq_topic, "waiting": None, "checkpoint": None} for q in DLQ_PATH if q not in dlq_states]
                names = "; ".join(f"{b['query']} {b['waiting']} messages behind on {b['topic']}" if b["waiting"] is not None else
                                  f"{b['query']} not checked, reject is still behind" for b in behind)
                message = (f"{DRAIN_ERROR}: the streaming job did not catch up in {timeout} s. Still behind: {names}. "
                           "Reconciliation was not started on a partial drain; check the pipeline log and run again.")
                return False, message, {"code": DRAIN_ERROR, "behind": behind}, ""
            ctx.sleep(interval)
            waited += interval
    return timed_step("drain", "Streaming job catches up", body, ctx.clock)


def _manifest(ctx):
    path = ctx.state().get("manifest")
    if not path:
        raise RuntimeError("no simulator manifest: the simulate step did not finish")
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _load_reconcile(ctx):
    import importlib.util
    spec = importlib.util.spec_from_file_location("reconcile_run", ctx.scripts_dir / "reconcile_run.py")
    module = importlib.util.module_from_spec(spec)
    import sys
    sys.path.insert(0, str(ctx.scripts_dir))
    spec.loader.exec_module(module)
    return module


def step_reconcile_lake(ctx):
    def body():
        rows = _load_reconcile(ctx).reconcile(_manifest(ctx), ctx.lake)
        failed = [name for name, _w, _g, ok in rows if not ok]
        table = [{"check": n, "expected": w, "actual": g, "ok": ok} for n, w, g, ok in rows]
        return not failed, ("every count in the lake matches the manifest" if not failed else "differences: " + ", ".join(failed)), {"rows": table}, ""
    return timed_step("reconcile_lake", "Lake against the manifest", body, ctx.clock)


def window(manifest):
    start = parse_stamp(manifest["started_at"]) - WINDOW_SLACK
    end = parse_stamp(manifest["ended_at"]) + WINDOW_SLACK
    return start, end


def step_reconcile_sql(ctx):
    def body():
        manifest = _manifest(ctx)
        start, end = window(manifest)
        want = manifest["expected_after_pipeline"]
        params = (_naive(start), _naive(end))
        facts = _sql(ctx, "SELECT COUNT(*) FROM dw.fact_sensor_reading WHERE ingest_ts >= ? AND ingest_ts <= ?", params)[0]
        late = _sql(ctx, "SELECT COUNT(*) FROM dw.fact_sensor_reading WHERE is_late = 1 AND ingest_ts >= ? AND ingest_ts <= ?", params)[0]
        dlq = _sql(ctx, "SELECT COUNT(*) FROM ops.dlq_event WHERE received_ts >= ? AND received_ts <= ?", params)[0]
        rows = [("facts in SQL Server (valid unique events)", want["valid_unique_events"], int(facts)),
                ("late rows in SQL Server", want["late_events"], int(late)),
                ("dead letters in SQL Server", want["dlq_total"], int(dlq))]
        table = [{"check": n, "expected": w, "actual": g, "ok": w == g} for n, w, g in rows]
        failed = [r["check"] for r in table if not r["ok"]]
        return not failed, ("SQL Server holds exactly what was sent" if not failed else "differences: " + ", ".join(failed)), {"rows": table}, ""
    return timed_step("reconcile_sql", "SQL Server against the manifest", body, ctx.clock)


def step_batch_jobs(ctx):
    import sys
    from src.orchestration.batch_log import run_job, write_cycle_report

    def body():
        today = ctx.clock().date().isoformat()
        jobs = (("gold_backfill", ["gold_backfill.py", "--from", today, "--to", today]),
                ("compute_metrics", ["compute_metrics.py", "--day", today]),
                ("run_dq", ["run_dq.py", "--day", today]))
        results, output = [], ""
        for name, command in jobs:
            record, code = run_job(name, [sys.executable, str(ctx.scripts_dir / command[0]), *command[1:]], run_id=ctx.run_id,
                                   report_root=ctx.run_dir.parent.parent, cwd=str(ctx.project_root), timeout=900, connect_fn=ctx.connect, clock=ctx.clock)
            results.append({"job": name, "status": record.status, "seconds": record.seconds, "outcome": record.summary, "output": record.output_tail[-6:]})
            output += f"[{name}] {record.summary}\n"
        failed = [r["job"] for r in results if r["status"] != OK]
        return not failed, ("all three batch jobs passed" if not failed else "failed: " + ", ".join(failed)), {"jobs": results}, output
    return timed_step("batch_jobs", "Batch jobs (gold_backfill, metrics, data quality)", body, ctx.clock)


def kpi_rows(m):
    """The KPI table from measured numbers. A value that is None was not measurable and is shown as such, not as a pass."""
    def row(name, target, value, unit, ok):
        shown = "not measured" if value is None else f"{value:g} {unit}".strip()
        return {"kpi": name, "target": target, "measured": shown, "result": "not measured" if value is None else ("met" if ok else "NOT met")}
    rate = m.get("achieved_rate")
    out = [
        row("Throughput (events served per second)", f"at least {KPI_THROUGHPUT_SHARE:.0%} of the configured {m.get('rate', 0):g}/s", rate, "events/s",
            rate is not None and rate >= KPI_THROUGHPUT_SHARE * m.get("rate", 0)),
        row("Latency median (Kafka to queryable)", f"at most {KPI_LATENCY_P50_S:g} s", m.get("latency_p50"), "s", (m.get("latency_p50") or 0) <= KPI_LATENCY_P50_S),
        row("Latency 95th percentile", f"at most {KPI_LATENCY_P95_S:g} s", m.get("latency_p95"), "s", (m.get("latency_p95") or 0) <= KPI_LATENCY_P95_S),
        row("Freshness (longest gap between served rows of a site)", f"at most {KPI_FRESHNESS_S:g} s", m.get("freshness_gap"), "s", (m.get("freshness_gap") or 0) <= KPI_FRESHNESS_S),
        row(f"Consumer lag (oldest waiting message, highest after the first {m.get('lag_grace_s', DEFAULT_LAG_GRACE):g} s)", f"at most {KPI_LAG_S:g} s", m.get("lag_max_s"), "s", (m.get("lag_max_s") or 0) <= KPI_LAG_S),
    ]
    median = m.get("lag_median_s")
    out.append({"kpi": "Consumer lag, median after the start-up grace (for context)", "target": "no target; the highest value above is the one judged",
                "measured": "not measured" if median is None else f"{median:g} s", "result": "not measured" if median is None else "for information"})
    for component in ("kafka", "sql_server", "streaming_job"):
        value = m.get("uptime", {}).get(component)
        out.append(row(f"Uptime {component} (checks that passed)", f"at least {KPI_UPTIME_PCT:g} %", value, "%", (value or 0) >= KPI_UPTIME_PCT))
    return out


def step_kpis(ctx):
    def body():
        state = ctx.state()
        start = parse_stamp(state["started_at"])
        end = ctx.clock()
        seconds = state.get("run_seconds") or ctx.duration
        p = (_naive(start), _naive(end))
        m = {"rate": state.get("rate", ctx.rate)}
        served = int(_sql(ctx, "SELECT COUNT(*) FROM dw.fact_sensor_reading WHERE served_ts >= ? AND served_ts <= ?", p)[0])
        m["facts_served"], m["achieved_rate"] = served, round(served / seconds, 1)
        lat = """SELECT DISTINCT PERCENTILE_CONT({q}) WITHIN GROUP (ORDER BY lat) OVER () FROM
                 (SELECT DATEDIFF(millisecond, ingest_ts, served_ts) / 1000.0 AS lat FROM dw.fact_sensor_reading
                  WHERE served_ts >= ? AND served_ts <= ?) x"""
        for key, q in (("latency_p50", 0.5), ("latency_p95", 0.95)):
            row = _sql(ctx, lat.format(q=q), p)
            m[key] = None if row is None or row[0] is None else round(float(row[0]), 2)
        row = _sql(ctx, """SELECT MAX(gap) FROM (SELECT DATEDIFF(millisecond, LAG(served_ts) OVER (PARTITION BY site_key ORDER BY served_ts), served_ts) / 1000.0 AS gap
                           FROM dw.fact_sensor_reading WHERE served_ts >= ? AND served_ts <= ?) g""", p)
        m["freshness_gap"] = None if row is None or row[0] is None else round(float(row[0]), 2)
        # Start-up grace: readings in the first lag_grace seconds after the simulator starts are shown, not judged.
        grace_from = start
        manifest_path = state.get("manifest")
        if manifest_path:
            try:
                grace_from = max(start, parse_stamp(json.loads(Path(manifest_path).read_text(encoding="utf-8"))["started_at"]))
            except (OSError, ValueError, KeyError):
                pass
        grace_end = grace_from + timedelta(seconds=ctx.lag_grace)
        after = (_naive(grace_end), _naive(end))
        first = (p[0], _naive(grace_end))
        m["lag_grace_s"] = ctx.lag_grace
        lag = "SELECT {agg} FROM ops.pipeline_metric WHERE metric_name = '{name}' AND metric_ts {lower} ? AND metric_ts <= ?"
        def lag_value(agg, name, bounds, lower, scale=1.0, whole=False):
            row = _sql(ctx, lag.format(agg=agg, name=name, lower=lower), bounds)
            return None if row is None or row[0] is None else (int(row[0]) if whole else round(float(row[0]) / scale, 2))
        m["lag_max_s"] = lag_value("MAX(metric_value)", "consumer_lag_ms", after, ">", 1000.0)
        m["lag_max_messages"] = lag_value("MAX(metric_value)", "consumer_lag_messages", after, ">", whole=True)
        row = _sql(ctx, """SELECT DISTINCT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY metric_value) OVER () FROM ops.pipeline_metric
                           WHERE metric_name = 'consumer_lag_ms' AND metric_ts > ? AND metric_ts <= ?""", after)
        m["lag_median_s"] = None if row is None or row[0] is None else round(float(row[0]) / 1000.0, 2)
        m["lag_startup_s"] = lag_value("MAX(metric_value)", "consumer_lag_ms", first, ">=", 1000.0)
        m["lag_startup_messages"] = lag_value("MAX(metric_value)", "consumer_lag_messages", first, ">=", whole=True)
        m["uptime"] = {}
        conn = ctx.connect()
        try:
            cursor = conn.cursor().execute("SELECT component, COUNT(*), SUM(CAST(ok AS INT)) FROM ops.health_check "
                                           "WHERE checked_at >= ? AND checked_at <= ? GROUP BY component", *p)
            for component, total, good in cursor.fetchall():
                m["uptime"][component] = round(100.0 * (good or 0) / total, 2) if total else None
        finally:
            conn.close()
        m["corrected_windows"] = int(_sql(ctx, "SELECT COUNT(*) FROM dw.agg_sensor_1min_site WHERE last_corrected_at >= ?", (p[0],))[0])
        m["late_rows"] = int(_sql(ctx, "SELECT COUNT(*) FROM dw.fact_sensor_reading WHERE is_late = 1 AND served_ts >= ? AND served_ts <= ?", p)[0])
        rows = kpi_rows(m)
        missed = [r["kpi"] for r in rows if r["result"] == "NOT met"]
        unmeasured = [r["kpi"] for r in rows if r["result"] == "not measured"]
        summary = ("every KPI met" if not missed and not unmeasured else
                   (f"KPIs not met: {len(missed)}" if missed else "") + ("; " if missed and unmeasured else "") +
                   (f"not measured: {len(unmeasured)}" if unmeasured else ""))
        return not missed, summary, {"measured": m, "kpis": rows}, ""
    return timed_step("kpis", "KPIs for the run window", body, ctx.clock)


STEP_FUNCTIONS = {"preflight": step_preflight, "baseline": step_baseline, "simulate": step_simulate, "drain": step_drain,
                  "reconcile_lake": step_reconcile_lake, "reconcile_sql": step_reconcile_sql, "batch_jobs": step_batch_jobs, "kpis": step_kpis}
DEPENDS_ON_START = set(STEPS[1:])


def run_step(ctx, name):
    """Run one step and store its record. A step that needs an earlier one that failed is recorded as skipped."""
    if name != "preflight" and name != "baseline":
        earlier = [load_step(ctx, n) for n in STEPS[:STEPS.index(name)]]
        blocked = [r.name for r in earlier if r is not None and r.status == FAIL and r.name in ("preflight", "baseline", "simulate")]
        if blocked:
            now = stamp(ctx.clock())
            record = StepRecord(name, name, SKIPPED, now, now, 0.0, f"skipped: {blocked[0]} failed")
            write_json(ctx.step_path(name), record.to_dict())
            return record
    record = STEP_FUNCTIONS[name](ctx)
    write_json(ctx.step_path(name), record.to_dict())
    return record


def load_step(ctx, name):
    try:
        return StepRecord.from_dict(json.loads(ctx.step_path(name).read_text(encoding="utf-8")))
    except (OSError, ValueError):
        return None


# ---- report ------------------------------------------------------------------------------------------------------

def _md_table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    for row in rows:
        lines.append("| " + " | ".join(str(c).replace("|", "/").replace("\n", " ") for c in row) + " |")
    return lines


def build_report(ctx):
    """The report as (markdown, data). Steps that never ran are listed as 'not run'."""
    records = [load_step(ctx, n) for n in STEPS]
    state = ctx.state()
    steps = [r for r in records if r is not None]
    passed = bool(steps) and len(steps) == len(STEPS) and all(r.ok for r in steps)
    kpis = next((r.details.get("kpis") for r in steps if r.name == "kpis"), None)
    sim = next((r for r in steps if r.name == "simulate"), None)
    data = {"run_id": ctx.run_id, "result": "passed" if passed else "failed", "started_at": state.get("started_at"),
            "ready_wait_seconds": state.get("ready_wait", ctx.ready_wait), "duration_seconds": state.get("duration", ctx.duration), "rate": state.get("rate", ctx.rate),
            "extra_field_pct": state.get("extra_field_pct", ctx.extra_field_pct), "steps": [r.to_dict() for r in steps], "kpis": kpis}
    lines = [f"# Full run report, {ctx.run_id}", "",
             f"Result: **{'PASSED' if passed else 'FAILED or incomplete'}**. Run window starts {state.get('started_at', 'unknown')} (UTC); "
             f"{state.get('duration', ctx.duration)} s at {state.get('rate', ctx.rate):g} events per second; "
             f"{state.get('extra_field_pct', ctx.extra_field_pct):g}% of valid events carry an extra field. "
             f"Preflight waits up to {state.get('ready_wait', ctx.ready_wait):g} s for the streaming job to be ready.", "",
             "## What the run did, in order", ""]
    lines += _md_table(["Step", "Result", "Started (UTC)", "Seconds", "What happened"],
                       [(f"{i}. {r.title}", {"ok": "passed", "fail": "FAILED", "skipped": "skipped"}[r.status], r.started_at[11:19], r.seconds, r.summary)
                        for i, r in enumerate(steps, 1)])
    missing = [n for n, r in zip(STEPS, records) if r is None]
    if missing:
        lines += ["", "Not run: " + ", ".join(missing) + "."]
    lines += ["", "## The real-life workflow this run exercised", ""]
    lines += _md_table(["#", "Stage", "Component", "Where the result lands"], WORKFLOW)
    if sim and sim.details.get("events_queued") is not None:
        d = sim.details
        lines += ["", "## What was sent", "", f"{d['events_delivered']} of {d['events_queued']} events were confirmed by Kafka.", ""]
        lines += _md_table(["Kind", "Confirmed events"], sorted(d["delivered_by_kind"].items()))
    for name, heading in (("reconcile_lake", "## Lake against the manifest"), ("reconcile_sql", "## SQL Server against the manifest")):
        rec = next((r for r in steps if r.name == name), None)
        if rec and rec.details.get("rows"):
            lines += ["", heading, ""]
            lines += _md_table(["Check", "Expected", "Actual", "Result"], [(r["check"], r["expected"], r["actual"], "match" if r["ok"] else "DIFFERENT") for r in rec.details["rows"]])
    jobs = next((r.details.get("jobs") for r in steps if r.name == "batch_jobs"), None)
    if jobs:
        lines += ["", "## Batch jobs", ""]
        lines += _md_table(["Job", "Result", "Seconds", "Outcome"], [(j["job"], "passed" if j["status"] == OK else "FAILED", j["seconds"], j["outcome"]) for j in jobs])
    if kpis:
        lines += ["", "## KPIs for the run window", ""]
        lines += _md_table(["KPI", "Target", "Measured", "Result"], [(k["kpi"], k["target"], k["measured"], k["result"]) for k in kpis])
        measured = next((r.details.get("measured") for r in steps if r.name == "kpis"), None) or {}
        if "lag_grace_s" in measured:
            startup = measured.get("lag_startup_s")
            shown = ("no reading in that period" if startup is None else
                     f"{startup:g} s" + (f" ({measured['lag_startup_messages']:,} messages)" if measured.get("lag_startup_messages") is not None else ""))
            lines += ["", f"Consumer lag in the first {measured['lag_grace_s']:g} s (startup, not judged): {shown}"]
    for r in steps:
        if r.status == FAIL:
            lines += ["", f"## Problem in step: {r.title}", "", r.summary]
            if r.details.get("checks"):
                lines += [""] + _md_table(["Check", "Result", "Detail"], [(c["check"], "ok" if c["ok"] else "FAILED", c["detail"]) for c in r.details["checks"]])
            if r.output_tail:
                lines += ["", "```", *r.output_tail[-12:], "```"]
    lines += ["", "## How to read this", "",
              "Every number comes from the run itself: the simulator's manifest, the lake, SQL Server and the monitor's tables. "
              "A KPI marked *not measured* had no data in the run window; it is not a pass. "
              "Freshness here is the longest gap between rows served for one site, because the dashboard's live freshness needs a running stream after the run."]
    return "\n".join(lines) + "\n", data


def write_report(ctx):
    text, data = build_report(ctx)
    (ctx.run_dir).mkdir(parents=True, exist_ok=True)
    (ctx.run_dir / "report.md").write_text(text, encoding="utf-8", newline="\n")
    write_json(ctx.run_dir / "report.json", data)
    return ctx.run_dir / "report.md", data["result"] == "passed"
