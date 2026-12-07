"""Fail fast, with a clear message, when Kafka or a topic is not available."""

import logging

from src.common.errors import DependencyError, kafka_unreachable, TOPIC_MISSING_HINT

log = logging.getLogger(__name__)


def check_kafka(bootstrap, required_topics=(), *, timeout=8.0):
    """Raise DependencyError if the broker cannot be reached or a topic is missing."""
    try:
        from confluent_kafka import KafkaException
        from confluent_kafka.admin import AdminClient
    except ImportError:
        log.warning("confluent_kafka is not installed; skipping the Kafka availability check.")
        return

    admin = AdminClient({"bootstrap.servers": bootstrap, "log_level": 0})
    try:
        metadata = admin.list_topics(timeout=timeout)
    except KafkaException:
        raise kafka_unreachable(bootstrap) from None

    missing = [
        topic for topic in required_topics
        if topic not in metadata.topics or metadata.topics[topic].error is not None
    ]
    if missing:
        raise DependencyError(
            "E-DEP-002",
            f"The Kafka topic does not exist: {', '.join(missing)}.",
            TOPIC_MISSING_HINT,
        )
