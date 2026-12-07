"""Tell the operator when the job starts without saved progress (decision D53).

With no checkpoint, `KAFKA_STARTING_OFFSETS=earliest` makes every query read the whole topic again, and the first batch
can run for a long time. One log line at start-up says so, with the number of messages that will be read.
"""
import logging
from pathlib import Path

log = logging.getLogger(__name__)


def has_checkpoint(lake):
    """True when any query under LAKE_ROOT/_checkpoints has written the offsets of a batch."""
    base = Path(lake) / "_checkpoints"
    if not base.is_dir():
        return False
    return any(p.name.isdigit() for query in base.iterdir() if query.is_dir() for p in (query / "offsets").glob("*"))


def messages_to_read(bootstrap, topic, consumer_factory=None):
    """Sum over partitions of (end offset - beginning offset). The beginning is not 0 once retention has deleted old messages."""
    from src.monitoring.health import offset_range
    if consumer_factory is None:
        from confluent_kafka import Consumer

        def consumer_factory():
            return Consumer({"bootstrap.servers": bootstrap, "group.id": "iot-fresh-start", "enable.auto.commit": False,
                             "log_level": 0, "socket.timeout.ms": 5000, "session.timeout.ms": 10000})
    consumer = consumer_factory()
    try:
        return sum(high - low for low, high in offset_range(consumer, topic).values())
    finally:
        try:
            consumer.close()
        except Exception:  # noqa: BLE001
            pass


def log_fresh_start(lake, bootstrap, topic, starting, consumer_factory=None):
    """Log once when no checkpoint exists. Returns the message count (None when not logged or not countable)."""
    if has_checkpoint(lake):
        return None
    where = "the beginning" if starting == "earliest" else "the end"
    try:
        count = messages_to_read(bootstrap, topic, consumer_factory) if starting == "earliest" else None
    except Exception as exc:  # noqa: BLE001 - a missing count must never stop the job
        log.info("no checkpoint found: reading %s from %s (message count not available: %s)", topic, where, type(exc).__name__)
        return None
    log.info("no checkpoint found: reading %s from %s%s", topic, where, f" ({count} messages)" if count is not None else "")
    return count
