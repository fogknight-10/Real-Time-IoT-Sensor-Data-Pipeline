"""The pipeline against a REAL Kafka broker and the REAL Spark Kafka connector (needs the isolated test stack).

Every unit test feeds the pipeline from a file-based stand-in, so none of them touched the Kafka source or its jars. In the
first real run (v8.1) a missing jar crashed every query at start-up and nothing noticed. These tests close that gap:

    docker compose --env-file .env.test -p capstone-test up -d --build
    docker compose --env-file .env.test -p capstone-test exec dev pytest tests/integration -q

They are skipped unless RUN_KAFKA_INTEGRATION=1 (the test stack's dev container sets it). They create their own temporary
topics and lake, and delete the topics afterwards.
"""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import pyarrow.dataset as ds
import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_KAFKA_INTEGRATION") != "1",
    reason="Set RUN_KAFKA_INTEGRATION=1 to enable Kafka integration tests (isolated test stack)",
)

from confluent_kafka import Consumer, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from src.common.reference import load_reference  # noqa: E402
from src.simulator.simulator import make_event  # noqa: E402
from src.streaming.liveness import KAFKA_CLASSES, missing_classes, preflight_kafka_connector  # noqa: E402
from src.streaming.pipeline import (  # noqa: E402
    kafka_reject_writer, reference_frames, start_dlq_persister, start_validation_queries)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
LAYER = "sensor_events"


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("pipeline-kafka-it").config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


@pytest.fixture()
def topics():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    suffix = uuid.uuid4().hex[:8]
    names = (f"it.raw.{suffix}", f"it.dlq.{suffix}")
    config = {"message.timestamp.type": "LogAppendTime"}      # the same as the real topics: ingest_ts = broker append time
    for future in admin.create_topics([NewTopic(n, num_partitions=1, replication_factor=1, config=config) for n in names]).values():
        future.result(timeout=30)
    yield names
    for future in admin.delete_topics(list(names)).values():
        try:
            future.result(timeout=30)
        except Exception:
            pass


def end_offset(topic):
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"it-{uuid.uuid4()}", "enable.auto.commit": False})
    try:
        return consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)[1]
    finally:
        consumer.close()


def test_the_kafka_connector_classes_load_in_this_image(spark):
    """The test that would have caught v8.1: a missing KafkaConfigUpdater fails here, in one second, with its name."""
    assert missing_classes(spark) == [], f"missing from the image: {missing_classes(spark)}"
    preflight_kafka_connector(spark)
    assert len(KAFKA_CLASSES) == 4


def wait_until(condition, seconds, what):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if condition():
            return
        time.sleep(1)
    raise AssertionError(f"timed out after {seconds} s waiting for {what}")


def test_valid_events_reach_clean_and_invalid_events_reach_the_dlq(spark, topics, tmp_path):
    raw_topic, dlq_topic = topics
    reference = load_reference()
    devices = list(reference.active_devices().values())
    rng = random.Random(7)

    valid = [make_event(devices[i], reference.sensor_types, rng=rng) for i in range(6)]
    out_of_range = make_event(devices[7], reference.sensor_types, rng=rng)
    out_of_range["value"] = 99999.0
    payloads = [json.dumps(e, separators=(",", ":")) for e in valid + [out_of_range]] + ["{this is not json"]
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    for payload in payloads:
        producer.produce(raw_topic, payload.encode("utf-8"), key=b"k")
    producer.flush(15)
    assert end_offset(raw_topic) == len(payloads)

    devices_df, sensors_df = reference_frames(spark, reference)
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", raw_topic)
           .option("startingOffsets", "earliest").option("failOnDataLoss", "true").load())
    lake = tmp_path / "lake"
    start_validation_queries(raw, devices_df, sensors_df, lake, "2 minutes", "1 second", 20000,
                             kafka_reject_writer(BOOTSTRAP, dlq_topic, "1 second"), available_now=True, fast_trigger="1 second")
    # raw, clean and late stop by themselves (availableNow); the reject query runs on until the DLQ topic has its 2 messages
    wait_until(lambda: end_offset(dlq_topic) >= 2, 120, "two dead letters on the DLQ topic")
    for query in list(spark.streams.active):
        query.stop()

    dlq_in = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", dlq_topic)
              .option("startingOffsets", "earliest").load())
    start_dlq_persister(dlq_in, lake, "1 second", available_now=True)
    for query in list(spark.streams.active):
        query.awaitTermination(120)

    def rows(layer):
        folder = lake / layer / LAYER
        return ds.dataset(str(folder), format="parquet", partitioning="hive").to_table().to_pylist()

    assert len(rows("raw")) == len(payloads)
    assert {r["event_id"] for r in rows("clean")} == {e["event_id"] for e in valid}
    assert sorted(r["reason_code"] for r in rows("dlq")) == ["INVALID_JSON", "OUT_OF_RANGE"]
