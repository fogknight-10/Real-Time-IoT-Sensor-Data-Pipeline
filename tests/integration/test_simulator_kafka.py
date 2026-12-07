import json
import os
import random
import time
import uuid

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from src.common.reference import load_reference
from src.simulator.simulator import make_event

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_KAFKA_INTEGRATION") != "1",
    reason="Set RUN_KAFKA_INTEGRATION=1 to enable Kafka integration tests",
)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_INTEGRATION_TOPIC", "iot.sensor.integration-test")


def test_simulator_event_round_trips_through_kafka():
    reference = load_reference()
    device = next(iter(reference.active_devices().values()))
    device_id = device.device_id
    event = make_event(device, reference.sensor_types, rng=random.Random(1))
    expected_id = event["event_id"]
    payload = json.dumps(event, separators=(",", ":"), ensure_ascii=False)

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    metadata = admin.list_topics(timeout=10)
    if TOPIC not in metadata.topics:
        futures = admin.create_topics([
            NewTopic(TOPIC, num_partitions=1, replication_factor=1)
        ])
        futures[TOPIC].result(timeout=15)

    topic_metadata = admin.list_topics(TOPIC, timeout=10).topics[TOPIC]
    assert topic_metadata.error is None, f"Topic metadata error: {topic_metadata.error}"
    assert 0 in topic_metadata.partitions, f"Expected partition 0 in {TOPIC}"

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": f"depi-integration-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "enable.partition.eof": False,
    })
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "depi-iot-integration-test",
        "enable.idempotence": True,
        "acks": "all",
    })

    try:
        # Explicitly assign the partition and start at its current end offset.
        partition = TopicPartition(TOPIC, 0)
        low, high = consumer.get_watermark_offsets(partition, timeout=10)
        consumer.assign([TopicPartition(TOPIC, 0, high)])

        producer.produce(
            TOPIC,
            key=device_id.encode("utf-8"),
            value=payload.encode("utf-8"),
        )
        remaining = producer.flush(20)
        assert remaining == 0, f"{remaining} message(s) remain undelivered"

        deadline = time.monotonic() + 20
        received = None
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise AssertionError(f"Kafka consumer error: {message.error()}")

            candidate = json.loads(message.value().decode("utf-8"))
            if candidate.get("event_id") == expected_id:
                received = candidate
                break

        assert received is not None, (
            f"Did not receive event {expected_id} from {TOPIC}; "
            f"partition offsets before publish were low={low}, high={high}"
        )
        assert received == event
    finally:
        consumer.close()
        producer.flush(10)
