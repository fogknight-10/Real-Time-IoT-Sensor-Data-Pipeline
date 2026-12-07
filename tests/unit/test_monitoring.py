"""Consumer lag and health monitor, with a fake Kafka and a fake SQL Server (no live services needed)."""
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import sqlglot

from src.monitoring import health
from src.monitoring.health import Lag, Monitor, ProgressTracker, end_offsets, latest_committed_offsets, measure_lag, sql_time

ROOT = Path(__file__).resolve().parents[2]
TOPIC = "iot.sensor.raw"
T0 = datetime(2026, 12, 6, 10, 0, 0, tzinfo=timezone.utc)


# ---- fakes -----------------------------------------------------------------------------------------------
class FakeMessage:
    def __init__(self, when):
        self._ms = int(when.timestamp() * 1000)

    def error(self):
        return None

    def timestamp(self):
        return (2, self._ms)


class FakeConsumer:
    """ends: {partition: end offset}. first_message_age: seconds old of the first waiting message in every partition."""

    def __init__(self, ends, now=T0, first_message_age=0.0, fail=None):
        self.ends, self.now, self.age, self.fail, self.closed = ends, now, first_message_age, fail, False

    def list_topics(self, topic, timeout=5):
        if self.fail:
            raise self.fail
        partitions = {p: object() for p in self.ends}
        return type("M", (), {"topics": {topic: type("T", (), {"partitions": partitions})()}})()

    def get_watermark_offsets(self, tp, timeout=5):
        return 0, self.ends[tp.partition]

    def assign(self, partitions):
        self.assigned = partitions

    def poll(self, timeout):
        return FakeMessage(self.now - timedelta(seconds=self.age))

    def close(self):
        self.closed = True


class FakeSql:
    def __init__(self):
        self.rows, self.committed, self.closed = [], False, False

    def cursor(self):
        return self

    def execute(self, sql, *params):
        if sql.startswith("INSERT"):
            self.rows.append((sql.split()[2], params))
        return self

    def fetchone(self):
        return (1,)

    def commit(self):
        self.committed = True

    def rollback(self):
        pass

    def close(self):
        self.closed = True


def checkpoint(tmp_path, batches, committed_up_to):
    """batches: list of {partition: end offset}; commits exist for batches 0..committed_up_to."""
    (tmp_path / "offsets").mkdir(parents=True)
    (tmp_path / "commits").mkdir()
    for number, offsets in enumerate(batches):
        (tmp_path / "offsets" / str(number)).write_text(
            "v1\n" + json.dumps({"batchWatermarkMs": 0, "batchTimestampMs": 1}) + "\n"
            + json.dumps({TOPIC: {str(p): o for p, o in offsets.items()}}), encoding="utf-8")
        if number <= committed_up_to:
            (tmp_path / "commits" / str(number)).write_text('v1\n{"nextBatchWatermarkMs":0}', encoding="utf-8")
    return tmp_path


# ---- reading the checkpoint ------------------------------------------------------------------------------
def test_committed_offsets_come_from_the_last_committed_batch_not_the_last_started_one(tmp_path):
    folder = checkpoint(tmp_path, [{0: 10, 1: 20}, {0: 30, 1: 40}, {0: 99, 1: 99}], committed_up_to=1)
    assert latest_committed_offsets(folder, TOPIC) == {0: 30, 1: 40}


def test_no_commit_or_no_folder_means_nothing_committed_yet(tmp_path):
    assert latest_committed_offsets(tmp_path / "missing", TOPIC) == {}
    folder = checkpoint(tmp_path / "c", [{0: 10}], committed_up_to=-1)
    assert latest_committed_offsets(folder, TOPIC) == {}


def test_a_damaged_offsets_file_is_treated_as_nothing_committed(tmp_path):
    folder = checkpoint(tmp_path, [{0: 10}], committed_up_to=0)
    (folder / "offsets" / "0").write_text("v1\nnot json\n{broken", encoding="utf-8")
    assert latest_committed_offsets(folder, TOPIC) == {}


# ---- measuring the lag -----------------------------------------------------------------------------------
def test_end_offsets_lists_every_partition():
    assert end_offsets(FakeConsumer({0: 5, 1: 7, 2: 9}), TOPIC) == {0: 5, 1: 7, 2: 9}


def test_lag_counts_waiting_messages_and_the_age_of_the_oldest():
    consumer = FakeConsumer({0: 100, 1: 100, 2: 100}, first_message_age=4.5)
    lag = measure_lag(consumer, TOPIC, {0: 90, 1: 100, 2: 40}, {0: 100, 1: 100, 2: 100}, T0)
    assert lag == Lag(messages=70, seconds=4.5)


def test_no_waiting_messages_means_zero_lag():
    lag = measure_lag(FakeConsumer({0: 5}), TOPIC, {0: 5}, {0: 5}, T0)
    assert lag == Lag(0, 0.0)


def test_partitions_without_a_committed_offset_are_not_counted():
    assert measure_lag(FakeConsumer({0: 50}), TOPIC, {}, {0: 50}, T0).messages == 0


# ---- deciding whether the job is keeping up --------------------------------------------------------------
def test_caught_up_is_healthy():
    assert ProgressTracker().update({0: 5}, 0) == (True, "caught up")


def test_moving_offsets_are_healthy_even_when_messages_wait():
    tracker = ProgressTracker(allowed_stalls=2)
    for step in range(10):
        assert tracker.update({0: step}, 100)[0] is True


def test_a_stuck_job_fails_after_the_allowed_number_of_checks_and_recovers_when_it_moves():
    tracker = ProgressTracker(allowed_stalls=3)
    tracker.update({0: 5}, 10)
    results = [tracker.update({0: 5}, 10)[0] for _ in range(4)]
    assert results == [True, True, True, False]
    assert tracker.update({0: 6}, 10)[0] is True


def test_no_commit_with_waiting_messages_fails_after_the_grace_period():
    tracker = ProgressTracker(allowed_stalls=1)
    assert [tracker.update({}, 5)[0] for _ in range(3)] == [True, False, False]


# ---- the monitor, end to end -----------------------------------------------------------------------------
def make_monitor(tmp_path, consumer, sql, clock, **kwargs):
    folder = checkpoint(tmp_path, [{0: 10}], committed_up_to=0)
    return Monitor(TOPIC, folder, lambda: consumer, (lambda: sql) if not callable(sql) else sql, now=clock, **kwargs)


def test_a_healthy_cycle_writes_three_health_rows_and_two_lag_metrics(tmp_path):
    sql = FakeSql()
    consumer = FakeConsumer({0: 14}, first_message_age=2.0)
    outcome = make_monitor(tmp_path, consumer, sql, lambda: T0).run_once()
    health_rows = [p for t, p in sql.rows if t == "ops.health_check"]
    metric_rows = {p[1]: p[2] for t, p in sql.rows if t == "ops.pipeline_metric"}
    assert {p[1]: p[2] for p in health_rows} == {"kafka": 1, "sql_server": 1, "streaming_job": 1}
    assert metric_rows == {"consumer_lag_messages": 4, "consumer_lag_ms": 2000}
    assert sql.committed and sql.closed and consumer.closed
    assert outcome["pending"] == 0 and outcome["written"] == 5
    assert health_rows[0][0] == "2026-12-06 10:00:00.000"


def test_kafka_down_is_recorded_as_down_and_the_cycle_still_finishes(tmp_path):
    sql = FakeSql()
    outcome = make_monitor(tmp_path, FakeConsumer({0: 14}, fail=RuntimeError("boom")), sql, lambda: T0).run_once()
    states = {name: ok for name, ok, _ in outcome["results"]}
    assert states["kafka"] is False and states["sql_server"] is True
    assert outcome["lag"] is None
    assert not [p for t, p in sql.rows if t == "ops.pipeline_metric"]


def test_sql_down_keeps_the_rows_and_writes_them_later_with_their_original_times(tmp_path):
    clock = {"now": T0}
    sql = FakeSql()
    state = {"up": False}

    def connect():
        if not state["up"]:
            raise OSError("down")
        return sql

    monitor = make_monitor(tmp_path, FakeConsumer({0: 10}), connect, lambda: clock["now"])
    first = monitor.run_once()
    assert dict((n, ok) for n, ok, _ in first["results"])["sql_server"] is False
    assert first["written"] == 0 and first["pending"] == 5 and not sql.rows
    clock["now"] = T0 + timedelta(seconds=10)
    state["up"] = True
    second = monitor.run_once()
    assert second["pending"] == 0 and second["written"] == 10
    stamps = sorted({p[0] for t, p in sql.rows if t == "ops.health_check"})
    assert stamps == ["2026-12-06 10:00:00.000", "2026-12-06 10:00:10.000"]
    down_rows = [p for t, p in sql.rows if t == "ops.health_check" and p[1] == "sql_server" and p[2] == 0]
    assert len(down_rows) == 1 and down_rows[0][0] == "2026-12-06 10:00:00.000"


def test_a_failed_write_keeps_the_rows_for_the_next_cycle(tmp_path):
    class BrokenSql(FakeSql):
        def commit(self):
            raise OSError("write failed")

    monitor = make_monitor(tmp_path, FakeConsumer({0: 10}), BrokenSql(), lambda: T0)
    outcome = monitor.run_once()
    assert outcome["written"] == 0 and outcome["pending"] == 5


def test_the_pending_list_is_capped(tmp_path):
    monitor = make_monitor(tmp_path, FakeConsumer({0: 10}), lambda: (_ for _ in ()).throw(OSError("down")), lambda: T0)
    for _ in range(health.MAX_PENDING):
        monitor.run_once()
    assert len(monitor.pending) == health.MAX_PENDING


def test_an_idle_pipeline_with_an_empty_topic_is_healthy(tmp_path):
    monitor = Monitor(TOPIC, tmp_path / "nothing", lambda: FakeConsumer({0: 0, 1: 0}), lambda: FakeSql(), now=lambda: T0)
    outcome = monitor.run_once()
    assert dict((n, ok) for n, ok, _ in outcome["results"])["streaming_job"] is True


def test_sql_time_is_utc_with_milliseconds():
    assert sql_time(datetime(2026, 12, 6, 12, 0, 5, 123456, tzinfo=timezone(timedelta(hours=2)))) == "2026-12-06 10:00:05.123"


# ---- SQL and wiring --------------------------------------------------------------------------------------
def test_the_health_table_matches_the_insert_statements():
    ddl = (ROOT / "src/serving/sql/004_health.sql").read_text(encoding="utf-8")
    for statement in re.split(r"^\s*GO\s*$", ddl, flags=re.M):
        if statement.strip():
            sqlglot.parse(statement, read="tsql")
    columns = re.search(r"INSERT INTO ops\.health_check \(([^)]*)\)", health.INSERT_HEALTH).group(1)
    for column in (c.strip() for c in columns.split(",")):
        assert re.search(rf"\b{column}\b", ddl), column
    metric = re.search(r"INSERT INTO ops\.pipeline_metric \(([^)]*)\)", health.INSERT_METRIC).group(1)
    base = (ROOT / "src/serving/sql/003_ops.sql").read_text(encoding="utf-8")
    for column in (c.strip() for c in metric.split(",")):
        assert re.search(rf"\b{column}\b", base), column
    sqlglot.parse(health.INSERT_HEALTH.replace("?", "'x'"), read="tsql")


def test_the_setup_checks_for_the_health_table():
    from src.serving.db import REQUIRED_TABLES
    assert "ops.health_check" in REQUIRED_TABLES


def test_the_monitor_service_is_in_the_pipeline_profile_and_shares_the_settings():
    import yaml
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    service = compose["services"]["monitor"]
    assert service["profiles"] == ["pipeline"] and service["command"] == "python scripts/monitor.py"
    assert service["environment"]["LAKE_ROOT"] == compose["services"]["pipeline"]["environment"]["LAKE_ROOT"]
    assert "MONITOR_INTERVAL_SECONDS" in service["environment"]
    assert "MONITOR_INTERVAL_SECONDS=" in (ROOT / ".env.example").read_text(encoding="utf-8")


def test_the_monitor_reads_the_checkpoint_the_pipeline_writes():
    pipeline = (ROOT / "src/streaming/pipeline.py").read_text(encoding="utf-8")
    script = (ROOT / "scripts/monitor.py").read_text(encoding="utf-8")
    assert 'checkpoint("serve_facts")' in pipeline and '"_checkpoints" / "serve_facts"' in script


def test_the_output_line_is_readable():
    import importlib.util
    spec = importlib.util.spec_from_file_location("monitor_script", ROOT / "scripts/monitor.py")
    import sys
    sys.path.insert(0, str(ROOT / "scripts"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    line = module.describe({"time": "2026-12-06 10:00:00.000", "lag": Lag(4, 2.0), "written": 5, "pending": 0,
                            "results": [("kafka", True, ""), ("sql_server", False, ""), ("streaming_job", True, "")]})
    assert "sql_server DOWN" in line and "kafka OK" in line and "oldest waited 2.0 s" in line


# ---- first real run (v8.1): the job was dead and the monitor said healthy -------------------------------------
from src.streaming.liveness import heartbeat_path, write_heartbeat  # noqa: E402


def dead_job_monitor(tmp_path, ends, clock, **kwargs):
    """No committed batch (the checkpoint holds only 'metadata'), as after the NoClassDefFoundError."""
    folder = tmp_path / "serve_facts"
    folder.mkdir()
    (folder / "metadata").write_text('{"id":"x"}', encoding="utf-8")
    return Monitor(TOPIC, folder, lambda: FakeConsumer(ends), lambda: FakeSql(), now=clock, **kwargs)


def streaming(outcome):
    return next((ok, detail) for name, ok, detail in outcome["results"] if name == "streaming_job")


def test_no_commits_and_messages_waiting_is_down_after_the_allowed_checks(tmp_path):
    """(a) 66,667 unread messages, nothing committed: lag is not 0 and the job is down after allowed_stalls checks."""
    monitor = dead_job_monitor(tmp_path, {0: 23469, 1: 22533, 2: 20665}, lambda: T0, allowed_stalls=3)
    results = [monitor.run_once() for _ in range(5)]
    assert all(r["lag"] is None for r in results)
    assert [streaming(r)[0] for r in results] == [True, True, True, False, False]
    assert "no batch committed yet" in streaming(results[-1])[1] and "stalled" in streaming(results[-1])[1]


def test_a_stale_heartbeat_is_down_at_once(tmp_path):
    """(b) the job process is gone: heartbeat older than the limit, even though the topic is empty and nothing waits."""
    lake = tmp_path / "lake"
    write_heartbeat(heartbeat_path(lake), {"written_at": (T0 - timedelta(seconds=60)).isoformat(), "all_active": True,
                                           "missing": [], "queries": ["raw"]})
    monitor = dead_job_monitor(tmp_path, {0: 0}, lambda: T0, heartbeat_path=heartbeat_path(lake), heartbeat_stale_seconds=25)
    ok, detail = streaming(monitor.run_once())
    assert ok is False and "60 s old" in detail


def test_an_empty_topic_with_no_commits_still_waits_for_the_first_message(tmp_path):
    """(c) current behaviour kept (no heartbeat configured)."""
    monitor = dead_job_monitor(tmp_path, {0: 0, 1: 0}, lambda: T0)
    assert streaming(monitor.run_once()) == (True, "waiting for the first message")


def test_an_empty_topic_with_a_fresh_heartbeat_is_healthy_and_without_one_it_is_not(tmp_path):
    lake = tmp_path / "lake"
    write_heartbeat(heartbeat_path(lake), {"written_at": (T0 - timedelta(seconds=3)).isoformat(), "all_active": True,
                                           "missing": [], "queries": ["raw"]})
    alive = dead_job_monitor(tmp_path / "a", {0: 0}, lambda: T0, heartbeat_path=heartbeat_path(lake)) if (tmp_path / "a").mkdir() is None else None
    assert streaming(alive.run_once()) == (True, "waiting for the first message")
    gone = dead_job_monitor(tmp_path / "b", {0: 0}, lambda: T0, heartbeat_path=heartbeat_path(tmp_path / "nowhere")) if (tmp_path / "b").mkdir() is None else None
    ok, detail = streaming(gone.run_once())
    assert ok is False and "no heartbeat" in detail


def test_a_healthy_job_with_a_fresh_heartbeat_stays_up(tmp_path):
    lake = tmp_path / "lake"
    write_heartbeat(heartbeat_path(lake), {"written_at": T0.isoformat(), "all_active": True, "missing": [], "queries": ["raw"]})
    folder = checkpoint(tmp_path / "cp", [{0: 10}], committed_up_to=0)
    monitor = Monitor(TOPIC, folder, lambda: FakeConsumer({0: 10}), lambda: FakeSql(), now=lambda: T0,
                      heartbeat_path=heartbeat_path(lake))
    assert streaming(monitor.run_once()) == (True, "caught up")


def test_stopping_the_job_is_seen_by_the_next_check(tmp_path):
    from src.streaming.liveness import ProgressWatcher
    lake = tmp_path / "lake"
    watcher = ProgressWatcher(type("S", (), {"active": []})(), ["raw"], heartbeat_path(lake), clock=lambda: T0).start()
    watcher.stop()    # what docker compose stop pipeline does through the shutdown path
    folder = checkpoint(tmp_path / "cp", [{0: 10}], committed_up_to=0)
    monitor = Monitor(TOPIC, folder, lambda: FakeConsumer({0: 10}), lambda: FakeSql(), now=lambda: T0 + timedelta(seconds=10),
                      heartbeat_path=heartbeat_path(lake))
    ok, detail = streaming(monitor.run_once())
    assert ok is False and "stopped" in detail
