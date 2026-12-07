"""Create the raw and DLQ Kafka topics. Safe to re-run.

Topic names come from RAW_TOPIC / DLQ_TOPIC (see docker-compose.yml). Rename them
to match the project decision log if it uses different names.
"""
import os
import sys

import _common  # noqa: F401  (loads .env, puts the project root on sys.path)

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, NewTopic

from src.common.errors import run_cli
from src.common.kafka_check import check_kafka

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RAW = os.getenv("RAW_TOPIC", "iot.sensor.raw")
DLQ = os.getenv("DLQ_TOPIC", "iot.sensor.dlq")
SEVEN_DAYS_MS = str(7 * 24 * 60 * 60 * 1000)
# LogAppendTime makes the Kafka message timestamp the time the broker stored the event.
# The pipeline uses it as ingest_ts, so lateness and the latency KPI do not depend on a
# producer clock (Architecture I-2).
TOPIC_CONFIG = {"retention.ms": SEVEN_DAYS_MS, "message.timestamp.type": "LogAppendTime"}


def main():
    check_kafka(BOOTSTRAP)  # clear message if Kafka is not reachable
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "log_level": 0})
    existing = set(admin.list_topics(timeout=10).topics)

    new = [
        NewTopic(t, num_partitions=3, replication_factor=1, config=TOPIC_CONFIG)
        for t in (RAW, DLQ)
        if t not in existing
    ]
    for name, future in (admin.create_topics(new).items() if new else []):
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print("Topic already exists:", name)  # created by someone else a moment ago
                continue
            raise
        print("Created topic:", name)

    # Topics that already existed: make sure they have the settings the pipeline relies on.
    for name in (t for t in (RAW, DLQ) if t in existing):
        resource = ConfigResource(ConfigResource.Type.TOPIC, name, incremental_configs=[
            ConfigEntry(key, value, incremental_operation=AlterConfigOpType.SET)
            for key, value in TOPIC_CONFIG.items()
        ])
        admin.incremental_alter_configs([resource])[resource].result()
        print("Topic settings ensured:", name)


if __name__ == "__main__":
    sys.exit(run_cli(main, "topic setup", bootstrap=BOOTSTRAP))
