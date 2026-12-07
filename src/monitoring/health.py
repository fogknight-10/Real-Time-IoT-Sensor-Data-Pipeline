"""Consumer lag and component health (decisions D43 and D44, open points P-08 and P-10 closed).

The monitor runs beside the pipeline. Every MONITOR_INTERVAL_SECONDS it checks three components and writes
the result to SQL Server, where the Grafana dashboard reads it:

    kafka          the broker answers and the topic's offsets can be read
    sql_server     a login works
    streaming_job  the job is alive and keeping up. Alive: its heartbeat file (written every 5 s by the job, even when no
                   data arrives) is fresh and every query is active. Keeping up: the Kafka offset it last committed moves
                   forward while messages wait. A topic with messages and no committed batch counts as waiting, not as
                   "caught up" (first real run: the job was dead, the monitor said lag 0).

Consumer lag is read from the streaming job's checkpoint folder (the offsets of the last committed batch) and
from Kafka (the newest offsets). It is reported two ways: how many messages wait, and how many seconds the
oldest waiting message has waited. The second is the KPI (at most 5 s).

If SQL Server is down, results are kept in memory and written, with their original times, when it returns.
So an outage shows up as a gap in uptime instead of disappearing.
"""
import json
import logging
from collections import namedtuple
from datetime import datetime, timezone
from pathlib import Path

from src.streaming.liveness import heartbeat_status

log = logging.getLogger(__name__)

Lag = namedtuple("Lag", "messages seconds")

INSERT_HEALTH = "INSERT INTO ops.health_check (checked_at, component, ok, detail) VALUES (CAST(? AS DATETIME2(3)), ?, ?, ?)"
INSERT_METRIC = ("INSERT INTO ops.pipeline_metric (metric_ts, metric_name, metric_value, dimension) "
                 "VALUES (CAST(? AS DATETIME2(3)), ?, ?, ?)")
MAX_PENDING = 5000
DETAIL_MAX = 200


def sql_time(moment):
    """The form SQL Server's DATETIME2(3) accepts, in UTC."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.") + f"{moment.microsecond // 1000:03d}"


def _batch_ids(folder):
    if not folder.is_dir():
        return []
    return sorted(int(p.name) for p in folder.iterdir() if p.name.isdigit())


def latest_committed_offsets(checkpoint_dir, topic):
    """Next offset to read, per partition, as of the last committed micro-batch ({} if nothing is committed yet).

    Spark writes offsets/<n> before batch n runs and commits/<n> when it has finished. The last line of an
    offsets file holds the end offsets of that batch, which is where the next batch starts.
    """
    base = Path(checkpoint_dir)
    commits = _batch_ids(base / "commits")
    if not commits:
        return {}
    offsets_file = base / "offsets" / str(commits[-1])
    try:
        lines = offsets_file.read_text(encoding="utf-8").splitlines()
    except OSError:
        return {}
    for line in reversed(lines):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            per_topic = json.loads(line).get(topic)
        except ValueError:
            continue
        if isinstance(per_topic, dict):
            return {int(partition): int(offset) for partition, offset in per_topic.items()}
    return {}


def end_offsets(consumer, topic, timeout=5.0):
    """Newest offset per partition (the next offset Kafka will assign)."""
    from confluent_kafka import TopicPartition

    metadata = consumer.list_topics(topic, timeout=timeout)
    partitions = sorted(metadata.topics[topic].partitions)
    return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout)[1] for p in partitions}


def offset_range(consumer, topic, timeout=5.0):
    """(oldest, newest) offset per partition: the oldest is not 0 once retention has deleted old messages."""
    from confluent_kafka import TopicPartition

    metadata = consumer.list_topics(topic, timeout=timeout)
    partitions = sorted(metadata.topics[topic].partitions)
    out = {}
    for p in partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout)
        out[p] = (low, high)
    return out


def measure_lag(consumer, topic, committed, ends, now, poll_seconds=2.0):
    """Lag(messages waiting, age in seconds of the oldest one). Partitions with no committed offset are skipped."""
    from confluent_kafka import TopicPartition

    messages, oldest_age = 0, 0.0
    for partition, end in ends.items():
        start = committed.get(partition)
        if start is None or end <= start:
            continue
        messages += end - start
        consumer.assign([TopicPartition(topic, partition, start)])
        message = consumer.poll(poll_seconds)
        if message is None or message.error():
            continue
        kind, millis = message.timestamp()
        if millis and millis > 0:
            oldest_age = max(oldest_age, (now - datetime.fromtimestamp(millis / 1000, tz=timezone.utc)).total_seconds())
    return Lag(messages, round(max(oldest_age, 0.0), 3))


class ProgressTracker:
    """Decides whether the streaming job is keeping up.

    It is healthy when nothing waits, or when the committed offsets moved since the last check. It is
    unhealthy when messages wait and the offsets have not moved for more than `allowed_stalls` checks in a
    row (3 checks of 10 s by default: a slow batch is not an outage, a stuck job is).
    """

    def __init__(self, allowed_stalls=3):
        self.allowed_stalls = allowed_stalls
        self.stalls = 0
        self.previous = None

    def update(self, committed, waiting):
        if waiting == 0:
            self.stalls, self.previous = 0, committed
            return True, "caught up"
        moved = bool(committed) and committed != self.previous
        self.previous = committed
        if moved:
            self.stalls = 0
            return True, "processing" + ("" if waiting is None else f", {waiting} waiting")
        self.stalls += 1
        reason = "no batch committed yet" if not committed else "committed offsets did not move"
        if waiting is None:
            reason += " and the lag cannot be measured"
        if self.stalls > self.allowed_stalls:
            return False, f"stalled: {reason} for {self.stalls} checks"
        return True, f"waiting ({self.stalls}): {reason}"


class Monitor:
    def __init__(self, topic, checkpoint_dir, consumer_factory, sql_connect, now=None, allowed_stalls=3,
                 heartbeat_path=None, heartbeat_stale_seconds=25.0):
        self.topic = topic
        self.checkpoint_dir = checkpoint_dir
        self.consumer_factory = consumer_factory
        self.sql_connect = sql_connect
        self.now = now or (lambda: datetime.now(timezone.utc))
        self.tracker = ProgressTracker(allowed_stalls)
        self.pending = []
        self.heartbeat_path = heartbeat_path          # None: do not use the heartbeat (older behaviour, used by some tests)
        self.heartbeat_stale_seconds = heartbeat_stale_seconds

    def _kafka(self, moment):
        """Returns (ok, detail, committed, lag). `lag` is None when it could not be measured."""
        committed = latest_committed_offsets(self.checkpoint_dir, self.topic)
        consumer = None
        try:
            consumer = self.consumer_factory()
            ends = end_offsets(consumer, self.topic)
            if not committed and sum(ends.values()) > 0:
                lag = None   # nothing committed yet but messages exist: the lag is not 0, it is not measurable
            else:
                lag = measure_lag(consumer, self.topic, committed, ends, moment)
            return True, f"{len(ends)} partitions readable", committed, lag, ends
        except Exception as exc:  # any Kafka failure is a failed check, not a crash of the monitor
            return False, f"Kafka check failed: {type(exc).__name__}"[:DETAIL_MAX], committed, None, {}
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass

    def _sql(self):
        try:
            conn = self.sql_connect()
            conn.cursor().execute("SELECT 1").fetchone()
            return True, "login works", conn
        except Exception as exc:
            return False, f"SQL Server check failed: {type(exc).__name__}"[:DETAIL_MAX], None

    def run_once(self):
        moment = self.now()
        kafka_ok, kafka_detail, committed, lag, ends = self._kafka(moment)
        sql_ok, sql_detail, conn = self._sql()
        waiting = lag.messages if lag is not None else None
        if kafka_ok and not committed and sum(ends.values()) == 0:
            stream_ok, stream_detail = True, "waiting for the first message"
        else:
            stream_ok, stream_detail = self.tracker.update(committed, waiting)
        if self.heartbeat_path is not None:
            alive, alive_detail = heartbeat_status(self.heartbeat_path, moment, self.heartbeat_stale_seconds)
            if not alive:
                stream_ok, stream_detail = False, alive_detail
        results = [("kafka", kafka_ok, kafka_detail), ("sql_server", sql_ok, sql_detail),
                   ("streaming_job", stream_ok, stream_detail)]
        stamp = sql_time(moment)
        for component, ok, detail in results:
            self.pending.append(("health", stamp, component, int(ok), detail[:DETAIL_MAX]))
        if lag is not None:
            self.pending.append(("metric", stamp, "consumer_lag_messages", int(lag.messages), None))
            self.pending.append(("metric", stamp, "consumer_lag_ms", int(round(lag.seconds * 1000)), None))
        del self.pending[:-MAX_PENDING]
        written = self._flush(conn) if conn is not None else 0
        return {"time": stamp, "results": results, "lag": lag, "written": written, "pending": len(self.pending)}

    def _flush(self, conn):
        """Write everything pending in one transaction. Failure keeps it for the next cycle."""
        try:
            cursor = conn.cursor()
            for item in self.pending:
                if item[0] == "health":
                    cursor.execute(INSERT_HEALTH, item[1], item[2], item[3], item[4])
                else:
                    cursor.execute(INSERT_METRIC, item[1], item[2], item[3], item[4])
            conn.commit()
            count = len(self.pending)
            self.pending.clear()
            return count
        except Exception as exc:
            log.warning("could not write monitoring rows (%s); keeping %d for the next check", type(exc).__name__, len(self.pending))
            try:
                conn.rollback()
            except Exception:
                pass
            return 0
        finally:
            try:
                conn.close()
            except Exception:
                pass
