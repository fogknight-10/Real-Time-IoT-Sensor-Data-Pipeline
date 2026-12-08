"""Start-up preflight, first-batch log line and heartbeat (decisions D48 and D49)."""
import json
import logging
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession

from src.common.errors import ConfigError
from src.streaming import liveness
from src.streaming.liveness import (KAFKA_CLASSES, ProgressWatcher, heartbeat_path, heartbeat_status, missing_classes,
                                    preflight_kafka_connector, read_heartbeat)

T0 = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)


# ---- preflight, against a real JVM ----------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("liveness").config("spark.ui.enabled", "false").getOrCreate()
    yield session
    session.stop()


def test_preflight_passes_when_every_class_loads(spark):
    assert missing_classes(spark, ("java.lang.String", "org.apache.spark.sql.SparkSession")) == []
    preflight_kafka_connector(spark, ("java.lang.String",))


def test_preflight_names_every_missing_class_and_exits_with_2(spark):
    """The unit-test environment has no Kafka jars, exactly like the v8.1 image: the preflight must refuse to start."""
    with pytest.raises(ConfigError) as err:
        preflight_kafka_connector(spark, ("java.lang.String", "org.apache.spark.kafka010.KafkaConfigUpdater", "no.such.Thing"))
    assert err.value.code == "E-CFG-006" and err.value.exit_code == 2
    assert "KafkaConfigUpdater" in err.value.message and "no.such.Thing" in err.value.message
    assert "docker compose build dev pipeline monitor init" in err.value.hint


def test_the_real_class_list_is_reported_when_the_image_lacks_the_jars(spark):
    missing = missing_classes(spark)
    assert "org.apache.spark.kafka010.KafkaConfigUpdater" in missing or missing == []   # empty only inside the real image


# ---- the watcher ----------------------------------------------------------------------------------------
class FakeQuery:
    def __init__(self, name, progress=()):
        self.name, self.recentProgress = name, list(progress)


class FakeStreams:
    def __init__(self, queries):
        self.active = queries


def progress(rows, batch=0):
    return {"batchId": batch, "numInputRows": rows, "sources": [{"endOffset": {"iot.sensor.raw": {"0": 42}}}]}


def watcher(tmp_path, queries, expected, clock=None):
    return ProgressWatcher(FakeStreams(queries), expected, heartbeat_path(tmp_path),
                           clock=clock or (lambda: T0), interval=0.05)


def test_the_heartbeat_lists_active_queries_and_missing_ones(tmp_path):
    w = watcher(tmp_path, [FakeQuery("raw"), FakeQuery("clean")], ["raw", "clean", "serve_facts"])
    w.tick()
    data = read_heartbeat(heartbeat_path(tmp_path))
    assert data["all_active"] is False and data["missing"] == ["serve_facts"] and data["queries"] == ["clean", "raw"]
    assert heartbeat_path(tmp_path).parent.name == "_checkpoints"


def test_the_heartbeat_is_healthy_when_every_expected_query_runs(tmp_path):
    watcher(tmp_path, [FakeQuery("raw")], ["raw"]).tick()
    assert heartbeat_status(heartbeat_path(tmp_path), T0 + timedelta(seconds=5), 25)[0] is True


def test_first_batch_line_is_logged_once_per_query(tmp_path, caplog):
    queries = [FakeQuery("raw", [progress(0), progress(120, batch=3)]), FakeQuery("clean", [progress(0)])]
    w = watcher(tmp_path, queries, ["raw", "clean"])
    with caplog.at_level(logging.INFO, logger=liveness.log.name):
        w.tick()
        w.tick()
    lines = [r.getMessage() for r in caplog.records if "First batch committed" in r.getMessage()]
    assert len(lines) == 1 and "raw batch 3, 120 rows" in lines[0] and "iot.sensor.raw" in lines[0]
    queries[1].recentProgress.append(progress(7, batch=1))
    with caplog.at_level(logging.INFO, logger=liveness.log.name):
        w.tick()
    assert sum("First batch committed: clean" in r.getMessage() for r in caplog.records) == 1


def test_a_watcher_error_is_logged_not_raised(tmp_path, caplog):
    class Broken:
        @property
        def active(self):
            raise RuntimeError("jvm gone")
    w = ProgressWatcher(Broken(), ["raw"], heartbeat_path(tmp_path), interval=0.01).start()
    import time
    time.sleep(0.2)
    w.stop()
    assert read_heartbeat(heartbeat_path(tmp_path))["stopped"] is True


def test_stop_writes_a_stopped_heartbeat(tmp_path):
    w = watcher(tmp_path, [FakeQuery("raw")], ["raw"]).start()
    w.stop()
    ok, detail = heartbeat_status(heartbeat_path(tmp_path), T0, 25)
    assert ok is False and "stopped" in detail


# ---- reading the heartbeat (what the monitor sees) --------------------------------------------------------
def test_no_heartbeat_file_means_the_job_is_not_running(tmp_path):
    ok, detail = heartbeat_status(heartbeat_path(tmp_path), T0, 25)
    assert ok is False and "no heartbeat" in detail and "docker compose ps" in detail


def test_a_stale_heartbeat_means_down(tmp_path):
    watcher(tmp_path, [FakeQuery("raw")], ["raw"]).tick()
    assert heartbeat_status(heartbeat_path(tmp_path), T0 + timedelta(seconds=24), 25)[0] is True
    ok, detail = heartbeat_status(heartbeat_path(tmp_path), T0 + timedelta(seconds=31), 25)
    assert ok is False and "31 s old" in detail


def test_a_damaged_heartbeat_file_means_down(tmp_path):
    path = heartbeat_path(tmp_path)
    path.parent.mkdir(parents=True)
    path.write_text("{broken", encoding="utf-8")
    assert heartbeat_status(path, T0, 25)[0] is False
    path.write_text(json.dumps({"all_active": True}), encoding="utf-8")
    assert heartbeat_status(path, T0, 25) == (False, "heartbeat file is not readable")


def test_a_stopped_query_means_down_even_with_a_fresh_heartbeat(tmp_path):
    watcher(tmp_path, [FakeQuery("raw")], ["raw", "dlq"]).tick()
    ok, detail = heartbeat_status(heartbeat_path(tmp_path), T0, 25)
    assert ok is False and "dlq" in detail
