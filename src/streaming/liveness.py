"""Start-up check of the Kafka connector, first-batch log line and the heartbeat file (decisions D48 and D49).

Why: in the first real run every query died at start-up with NoClassDefFoundError, the container restarted five
times, and the monitor still said "healthy" because nothing it looked at depended on the job being alive.

* preflight_kafka_connector(): load the Kafka classes before any query starts; a missing one is E-CFG-006 (exit 2).
* ProgressWatcher: every few seconds, writes LAKE_ROOT/_checkpoints/_heartbeat.json (which queries are active) and logs
  one "First batch committed" line per query. The monitor reads the file; a stale or stopped heartbeat means "down",
  whether or not any data is arriving.
"""
import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from src.common.errors import connector_incomplete

log = logging.getLogger(__name__)

KAFKA_CLASSES = (
    "org.apache.spark.sql.kafka010.KafkaSourceProvider",   # the connector
    "org.apache.spark.kafka010.KafkaConfigUpdater",        # token provider: the class the first real run could not find
    "org.apache.kafka.clients.consumer.KafkaConsumer",     # kafka-clients
    "org.apache.commons.pool2.impl.GenericKeyedObjectPool",  # commons-pool2
)
HEARTBEAT_FILE = "_heartbeat.json"
HEARTBEAT_INTERVAL_SECONDS = 5.0


def missing_classes(spark, classes=KAFKA_CLASSES):
    """Names the JVM behind this SparkSession cannot load."""
    loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()
    missing = []
    for name in classes:
        try:
            loader.loadClass(name)
        except Exception:  # Py4JJavaError wrapping ClassNotFoundException
            missing.append(name)
    return missing


def preflight_kafka_connector(spark, classes=KAFKA_CLASSES):
    """Raise ConfigError E-CFG-006 (exit 2: restarting cannot fix it) if any connector class is missing."""
    missing = missing_classes(spark, classes)
    if missing:
        raise connector_incomplete(missing)


def heartbeat_path(lake):
    return Path(lake) / "_checkpoints" / HEARTBEAT_FILE


def write_heartbeat(path, payload):
    """Atomic write, so the monitor never reads half a file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload), encoding="utf-8")
    os.replace(temporary, path)


def read_heartbeat(path):
    """The heartbeat as a dict, or None if the file is missing or unreadable."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def heartbeat_status(path, now, stale_after):
    """(ok, detail) for the monitor: fresh, every expected query active."""
    data = read_heartbeat(path)
    if data is None:
        return False, "no heartbeat: the streaming job is not running (check docker compose ps and the pipeline log)"
    try:
        age = (now - datetime.fromisoformat(data["written_at"])).total_seconds()
    except (KeyError, ValueError, TypeError):
        return False, "heartbeat file is not readable"
    if data.get("stopped"):
        return False, "the streaming job stopped"
    if age > stale_after:
        return False, f"heartbeat is {int(age)} s old (limit {int(stale_after)} s): the job is not running"
    if not data.get("all_active", False):
        return False, "a streaming query has stopped: " + (", ".join(data.get("missing", [])) or "unknown")
    return True, "heartbeat fresh, all queries active"


class ProgressWatcher:
    """Polls the running queries. `streams` is spark.streams (anything with .active -> objects with name, recentProgress)."""

    def __init__(self, streams, expected, path, interval=HEARTBEAT_INTERVAL_SECONDS, clock=None, logger=None):
        self.streams, self.expected, self.path = streams, list(expected), path
        self.interval = interval
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.log = logger or log
        self.reported = set()
        self._stop = threading.Event()
        self._thread = None

    def tick(self):
        queries = {q.name: q for q in self.streams.active}
        for name, query in queries.items():
            if name in self.reported:
                continue
            for progress in list(query.recentProgress or []):
                if progress.get("numInputRows", 0) > 0:
                    sources = progress.get("sources") or [{}]
                    self.log.info("First batch committed: %s batch %s, %s rows, end offsets %s", name,
                                  progress.get("batchId"), progress.get("numInputRows"), sources[0].get("endOffset"))
                    self.reported.add(name)
                    break
        missing = [name for name in self.expected if name not in queries]
        payload = {"written_at": self.clock().isoformat(), "pid": os.getpid(), "all_active": not missing,
                   "missing": missing, "queries": sorted(queries)}
        write_heartbeat(self.path, payload)
        return payload

    def _loop(self):
        while not self._stop.is_set():
            try:
                self.tick()
            except Exception as exc:  # the watcher must never take the job down; a missing heartbeat is the signal
                self.log.warning("heartbeat not written: %s", type(exc).__name__)
            self._stop.wait(self.interval)

    def start(self):
        self._thread = threading.Thread(target=self._loop, name="heartbeat", daemon=True)
        self._thread.start()
        return self

    def stop(self):
        """Write a final 'stopped' heartbeat so the monitor sees a clean stop at its next check."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=self.interval + 1)
        try:
            write_heartbeat(self.path, {"written_at": self.clock().isoformat(), "pid": os.getpid(),
                                        "all_active": False, "stopped": True, "missing": self.expected, "queries": []})
        except OSError:
            pass
