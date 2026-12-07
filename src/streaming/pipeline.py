"""Kafka-to-Parquet Structured Streaming pipeline for IoT sensor events.

Queries (one Spark application, local mode):
  raw    every message, unchanged            -> lake/raw/sensor_events      (partition ingest_date)
  clean  valid, on time, de-duplicated        -> lake/clean/sensor_events    (partition event_date)
  late   valid but behind the watermark       -> lake/late/sensor_events     (partition event_date)
  reject invalid messages                     -> DLQ Kafka topic (JSON, see _dlq_record)
  dlq    the DLQ topic, persisted             -> lake/dlq/sensor_events      (partition received_date)

Time rules (baseline D05, Architecture I-2): ingest_ts is the Kafka message timestamp
(the topic uses append time). An event is late when ingest_ts - event_ts is greater
than the watermark, so a replay classifies events the same way as the first run.
"""

import logging
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from src.common.errors import (
    DEFAULT_REASON_MESSAGE,
    REASON_MESSAGES,
    ROOT,
    ConfigError,
    env_bool,
    env_duration,
    env_int,
    run_cli,
)
from src.common.kafka_check import check_kafka
from src.common.reference import load_reference
from src.data_quality.event_validation import MAX_LENGTH, REQUIRED_FIELDS, STRING_FIELDS
from src.serving.db import check_sql_ready, connect as sql_connect
from src.serving.writer import DLQ_COLUMNS as SQL_DLQ_COLUMNS, ServingWriter
from src.streaming.deduplication import DEFAULT_WATERMARK, deduplicate_events
from src.streaming.liveness import ProgressWatcher, heartbeat_path, preflight_kafka_connector
from src.streaming.fresh_start import log_fresh_start
from src.streaming.spark_settings import configure, spark_settings

log = logging.getLogger("pipeline")

LAYER = "sensor_events"
UUID_REGEX = "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\\z"
TIMESTAMP_REGEX = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z\z"
NUMBER_TYPES = r"^(TINYINT|SMALLINT|INT|BIGINT|FLOAT|DOUBLE|DECIMAL)"

CLEAN_COLUMNS = ["event_id", "device_id", "site_id", "sensor_type", "value", "unit",
                 "event_ts", "ingest_ts", "event_date"]
DLQ_COLUMNS = ["reason_code", "reason_message", "event_id", "raw_payload", "payload_truncated",
               "kafka_partition", "kafka_offset", "received_ts"]
DLQ_SCHEMA = ("reason_code string, reason_message string, event_id string, raw_payload string, "
              "payload_truncated boolean, kafka_partition int, kafka_offset long, received_ts timestamp")


# ------------------------------------------------------------------ helpers

def _prepare_output_root(root: Path) -> None:
    """Make sure the data folder exists and can be written to before Spark starts."""
    try:
        root.mkdir(parents=True, exist_ok=True)
        probe = root / ".write_test"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink()
    except OSError as exc:
        raise ConfigError(
            "E-CFG-004",
            f"The data folder cannot be used: {root} ({exc.strerror}).",
            "Check LAKE_ROOT and the folder permissions. The default is data/lake in the repository.",
        ) from None


def _reason_message_column():
    """A plain-language message for each reason code, added to every DLQ record."""
    pairs = [F.lit(x) for code, text in REASON_MESSAGES.items() for x in (code, text)]
    return F.coalesce(
        F.create_map(*pairs)[F.col("reason_code")], F.lit(DEFAULT_REASON_MESSAGE)
    ).alias("reason_message")


def _shutdown(spark) -> None:
    """Stop every streaming query, then Spark, without hiding the original error."""
    for query in list(spark.streams.active):
        try:
            query.stop()
        except Exception:  # noqa: BLE001
            log.warning("Could not stop query %s cleanly", query.name)
    try:
        spark.stop()
    except Exception:  # noqa: BLE001
        pass


def reference_frames(spark, reference):
    """Static DataFrames of the active devices and the sensor types, for broadcast joins."""
    devices = spark.createDataFrame(
        [(d.device_id, d.site_id, d.sensor_type) for d in reference.active_devices().values()],
        "reg_device_id string, reg_site_id string, reg_sensor_type string",
    )
    sensors = spark.createDataFrame(
        [(s.name, s.unit, s.min_value, s.max_value) for s in reference.sensor_types.values()],
        "s_sensor_type string, s_unit string, s_min double, s_max double",
    )
    return devices, sensors


# --------------------------------------------------------------- validation

def _validated_stream(raw, devices_df, sensors_df):
    """Parse and validate Kafka records; same ordered checks as validate_event().

    Returns the original payload, the Kafka metadata, the parsed fields and
    reason_code (null when the event is valid).
    """
    parsed = (
        raw.select(
            F.col("value").cast("string").alias("raw_payload"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("ingest_ts"),
        )
        .withColumn("_v", F.try_parse_json("raw_payload"))
        .withColumn("_top", F.schema_of_variant(F.col("_v")))
    )
    for field in REQUIRED_FIELDS:
        # MISSING = key absent, VOID = JSON null, otherwise the JSON type (STRING, BIGINT, ...)
        parsed = parsed.withColumn(
            f"_k_{field}",
            F.coalesce(F.schema_of_variant(F.try_variant_get(F.col("_v"), f"$.{field}", "variant")),
                       F.lit("MISSING")),
        )
    for field in STRING_FIELDS + ("event_ts",):
        parsed = parsed.withColumn(field if field != "event_ts" else "event_ts_text",
                                   F.try_variant_get(F.col("_v"), f"$.{field}", "string"))
    parsed = (
        parsed.withColumn("value", F.try_variant_get(F.col("_v"), "$.value", "double"))
        .withColumn("event_ts", F.try_to_timestamp(F.col("event_ts_text")))
    )

    joined = (
        parsed.join(F.broadcast(devices_df), F.col("device_id") == F.col("reg_device_id"), "left")
        .join(F.broadcast(sensors_df), F.col("sensor_type") == F.col("s_sensor_type"), "left")
    )

    kinds = [F.col(f"_k_{f}") for f in REQUIRED_FIELDS]
    too_long = None
    for field, limit in MAX_LENGTH.items():
        cond = (F.length(F.col(field)) < 1) | (F.length(F.col(field)) > limit)
        too_long = cond if too_long is None else (too_long | cond)

    reason = (
        F.when(F.col("raw_payload").isNull() | F.col("_v").isNull(), "INVALID_JSON")
        .when(~F.col("_top").startswith("OBJECT"), "WRONG_TYPE")
        .when(F.greatest(*[(k == "MISSING").cast("int") for k in kinds]) == 1, "MISSING_FIELD")
        .when(F.greatest(*[(k == "VOID").cast("int") for k in kinds]) == 1, "NULL_VALUE")
        .when(F.greatest(*[(F.col(f"_k_{f}") != "STRING").cast("int") for f in STRING_FIELDS]) == 1, "WRONG_TYPE")
        .when(~F.col("_k_value").rlike(NUMBER_TYPES), "WRONG_TYPE")
        .when(~F.col("event_id").rlike(UUID_REGEX), "BAD_EVENT_ID")
        .when(too_long, "SCHEMA_VALIDATION_ERROR")
        .when((F.col("_k_event_ts") != "STRING") | ~F.col("event_ts_text").rlike(TIMESTAMP_REGEX)
              | F.col("event_ts").isNull(), "BAD_TIMESTAMP")
        .when(F.col("event_ts") > F.current_timestamp() + F.expr("INTERVAL 5 SECONDS"), "FUTURE_TIMESTAMP")
        .when(F.col("s_sensor_type").isNull(), "UNKNOWN_SENSOR_TYPE")
        .when(F.col("reg_device_id").isNull(), "UNKNOWN_DEVICE")
        .when(F.col("site_id") != F.col("reg_site_id"), "SITE_MISMATCH")
        .when(F.col("sensor_type") != F.col("reg_sensor_type"), "SENSOR_TYPE_MISMATCH")
        .when(F.col("unit") != F.col("s_unit"), "UNIT_MISMATCH")
        .when(~((F.col("value") >= F.col("s_min")) & (F.col("value") <= F.col("s_max"))), "OUT_OF_RANGE")
        .otherwise(F.lit(None).cast("string"))
    )
    return joined.withColumn("reason_code", reason).select(
        "raw_payload", "kafka_topic", "kafka_partition", "kafka_offset", "ingest_ts",
        "event_id", "device_id", "site_id", "sensor_type", "value", "unit", "event_ts",
        "reason_code",
    )


def _dlq_record(rejected, payload_max_chars: int):
    """The DLQ message: baseline ops.dlq_event columns plus a plain reason_message."""
    return rejected.select(
        "reason_code",
        _reason_message_column(),
        "event_id",
        F.substring("raw_payload", 1, payload_max_chars).alias("raw_payload"),
        (F.length("raw_payload") > payload_max_chars).alias("payload_truncated"),
        "kafka_partition",
        "kafka_offset",
        F.col("ingest_ts").alias("received_ts"),
        "device_id",
    )


# -------------------------------------------------------------------- main

def starting_offsets() -> str:
    """earliest (default) or latest. Spark ignores this once a checkpoint holds offsets (decision D48)."""
    value = os.getenv("KAFKA_STARTING_OFFSETS", "earliest").strip().lower()
    if value not in ("earliest", "latest"):
        raise ConfigError("E-CFG-001", f"KAFKA_STARTING_OFFSETS must be earliest or latest, but it is {value!r}.",
                          "Set it to earliest (default) or latest in .env.")
    return value


def expected_queries(serving: bool) -> list:
    """Names of the streaming queries that must all be running."""
    return ["raw", "clean", "late", "reject", "dlq"] + (["serve_facts", "serve_dlq"] if serving else [])


def main() -> None:
    """Start the streaming queries and wait for them."""
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    raw_topic = os.getenv("RAW_TOPIC", "iot.sensor.raw")
    dlq_topic = os.getenv("DLQ_TOPIC", "iot.sensor.dlq")
    lake = Path(os.getenv("LAKE_ROOT") or ROOT / "data" / "lake")
    watermark = env_duration("EVENT_WATERMARK", DEFAULT_WATERMARK)
    file_trigger = env_duration("TRIGGER_FILE_SINK", "10 seconds")
    fast_trigger = env_duration("TRIGGER_LATENCY_PATH", "2 seconds")
    payload_max = env_int("DLQ_PAYLOAD_MAX_CHARS", 20000, minimum=100)
    starting = starting_offsets()

    serving = env_bool("SERVING_ENABLED", True)

    reference = load_reference()  # ConfigError with the file and line if a file is wrong
    _prepare_output_root(lake)
    check_kafka(bootstrap, [raw_topic, dlq_topic])
    sql_writer = None
    if serving:
        check_sql_ready()                       # SQL Server up, tables created (scripts/init_db.py)
        sql_writer = ServingWriter(sql_connect)
    else:
        log.warning("SERVING_ENABLED is false: nothing is written to SQL Server (lake only).")
    log.info("Starting: %d devices, topic %s, lake %s, watermark %s",
             len(reference.active_devices()), raw_topic, lake, watermark)

    log_fresh_start(lake, bootstrap, raw_topic, starting)
    settings = spark_settings()
    log.info("Spark: %s shuffle partitions, console progress bar off", settings["spark.sql.shuffle.partitions"])
    spark = configure(SparkSession.builder.appName("iot-sensor-streaming-pipeline"), settings).getOrCreate()
    try:
        preflight_kafka_connector(spark)       # E-CFG-006 (exit 2, not retried) if an image jar is missing
        _run_queries(spark, reference, bootstrap, raw_topic, dlq_topic, lake, watermark,
                     file_trigger, fast_trigger, payload_max, starting, sql_writer)
    finally:
        _shutdown(spark)


TIME_TEXT = "yyyy-MM-dd HH:mm:ss.SSS"     # UTC text that SQL Server casts to DATETIME2(3); no time-zone guessing


def late_condition(watermark: str):
    """Late = Kafka ingest time minus event time is longer than the watermark (decision D22)."""
    return (F.col("ingest_ts") - F.col("event_ts")) > F.expr(f"INTERVAL {watermark}")


def facts_batch_function(writer):
    """foreachBatch function: send the batch's facts to SQL Server."""
    def run(batch_df, batch_id):
        rows = batch_df.select(
            "event_id", "device_id",
            F.date_format("event_ts", TIME_TEXT), F.date_format("ingest_ts", TIME_TEXT),
            F.col("value"), F.col("is_late").cast("int"),
        ).collect()
        writer.write_facts([tuple(r) for r in rows])
    return run


def dlq_batch_function(writer):
    """foreachBatch function: send the batch's dead letters to SQL Server."""
    def run(batch_df, batch_id):
        rows = batch_df.select(
            "reason_code", "reason_message", "event_id", "raw_payload",
            F.col("payload_truncated").cast("int"), "kafka_partition", "kafka_offset",
            F.date_format("received_ts", TIME_TEXT),
        ).collect()
        writer.write_dlq([tuple(r) for r in rows])
    return run


def start_serving_facts(valid, watermark, writer, trigger, checkpoint_path, available_now=False):
    """serve_facts: on-time (de-duplicated) and late valid events to SQL Server in one query."""
    columns = ["event_id", "device_id", "event_ts", "ingest_ts", "value"]
    on_time = (deduplicate_events(valid.filter(~late_condition(watermark)), watermark=watermark)
               .select(*columns).withColumn("is_late", F.lit(False)))
    late = valid.filter(late_condition(watermark)).select(*columns).withColumn("is_late", F.lit(True))
    return (
        on_time.unionByName(late).writeStream.queryName("serve_facts")
        .foreachBatch(facts_batch_function(writer))
        .option("checkpointLocation", checkpoint_path).trigger(**_trigger(trigger, available_now)).start()
    )


def _trigger(duration: str, available_now: bool) -> dict:
    """availableNow processes what is there and stops (used by tests); otherwise a steady interval."""
    return {"availableNow": True} if available_now else {"processingTime": duration}


def start_validation_queries(raw, devices_df, sensors_df, lake, watermark, file_trigger,
                             payload_max, reject_writer, available_now=False,
                             sql_writer=None, fast_trigger="2 seconds"):
    """Start raw, clean, late and reject from a stream shaped like Kafka's source columns.

    reject_writer(dlq_df) starts the query that sends rejected events to the DLQ.
    """
    def path(layer):
        return str(lake / layer / LAYER)

    def checkpoint(name):
        return str(lake / "_checkpoints" / name)

    def file_sink(df, name, layer, partition):
        return (
            df.writeStream.queryName(name).format("parquet").outputMode("append")
            .option("path", path(layer)).option("checkpointLocation", checkpoint(name))
            .partitionBy(partition).trigger(**_trigger(file_trigger, available_now)).start()
        )

    # raw: every message, unchanged
    file_sink(
        raw.select(
            F.col("value").cast("string").alias("raw_payload"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("ingest_ts"),
        ).withColumn("ingest_date", F.to_date("ingest_ts")),
        "raw", "raw", "ingest_date",
    )

    validated = _validated_stream(raw, devices_df, sensors_df)
    valid = validated.filter(F.col("reason_code").isNull())
    is_late = late_condition(watermark)

    def lake_columns(df):
        return df.withColumn("event_date", F.to_date("event_ts")).select(*CLEAN_COLUMNS)

    # clean: on time, duplicates within the watermark removed
    file_sink(lake_columns(deduplicate_events(valid.filter(~is_late), watermark=watermark)),
              "clean", "clean", "event_date")
    # late: valid but behind the watermark (corrected later by gold_backfill)
    file_sink(lake_columns(valid.filter(is_late)), "late", "late", "event_date")

    # serve_facts: the same valid events, to SQL Server (planned queries in the Architecture: Q2 serving)
    if sql_writer is not None:
        start_serving_facts(valid, watermark, sql_writer, fast_trigger, checkpoint("serve_facts"), available_now)

    # reject: invalid messages to the DLQ
    reject_writer(_dlq_record(validated.filter(F.col("reason_code").isNotNull()), payload_max),
                  checkpoint("reject"))


def kafka_reject_writer(bootstrap, dlq_topic, trigger):
    def write(dlq, checkpoint_path):
        (
            dlq.select(F.col("device_id").alias("key"), F.to_json(F.struct(*DLQ_COLUMNS)).alias("value"))
            .writeStream.queryName("reject").format("kafka").outputMode("append")
            .option("kafka.bootstrap.servers", bootstrap).option("topic", dlq_topic)
            .option("checkpointLocation", checkpoint_path).trigger(processingTime=trigger).start()
        )
    return write


def start_dlq_persister(dlq_in, lake, file_trigger, available_now=False, sql_writer=None, fast_trigger="2 seconds"):
    """dlq: the DLQ messages (a stream with a `value` column) persisted to Parquet."""
    parsed = dlq_in.select(F.from_json(F.col("value").cast("string"), DLQ_SCHEMA).alias("d")).select("d.*")
    if sql_writer is not None:
        (
            parsed.writeStream.queryName("serve_dlq").foreachBatch(dlq_batch_function(sql_writer))
            .option("checkpointLocation", str(lake / "_checkpoints" / "serve_dlq"))
            .trigger(**_trigger(fast_trigger, available_now)).start()
        )
    (
        parsed
        .withColumn("received_date", F.to_date("received_ts"))
        .writeStream.queryName("dlq").format("parquet").outputMode("append")
        .option("path", str(lake / "dlq" / LAYER)).option("checkpointLocation", str(lake / "_checkpoints" / "dlq"))
        .partitionBy("received_date").trigger(**_trigger(file_trigger, available_now)).start()
    )


def _run_queries(spark, reference, bootstrap, raw_topic, dlq_topic, lake, watermark,
                 file_trigger, fast_trigger, payload_max, starting, sql_writer=None):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    devices_df, sensors_df = reference_frames(spark, reference)
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", raw_topic)
        .option("startingOffsets", starting)
        .option("failOnDataLoss", "true")
        .load()
    )
    start_validation_queries(raw, devices_df, sensors_df, lake, watermark, file_trigger, payload_max,
                             kafka_reject_writer(bootstrap, dlq_topic, fast_trigger),
                             sql_writer=sql_writer, fast_trigger=fast_trigger)
    dlq_in = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap).option("subscribe", dlq_topic)
        .option("startingOffsets", "earliest").load()
    )
    start_dlq_persister(dlq_in, lake, file_trigger, sql_writer=sql_writer, fast_trigger=fast_trigger)
    watcher = ProgressWatcher(spark.streams, expected_queries(sql_writer is not None), heartbeat_path(lake)).start()
    log.info("All %d queries started; waiting for events (heartbeat: %s)", len(watcher.expected), watcher.path)
    try:
        spark.streams.awaitAnyTermination()
    finally:
        watcher.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(run_cli(main, "streaming pipeline", bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")))
