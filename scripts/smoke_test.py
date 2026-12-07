"""Health checks for the stack. Run: python scripts/smoke_test.py

Default (live stack) = read-only checks:
  - Kafka: lists topics.
  - SQL Server: reads the version from master and checks that the project database exists.
  - Parquet and Spark: write a tiny file into a temporary folder (not data/) and delete it afterwards.

Write tests run only in the isolated check stack (SMOKE_WRITE_TESTS=1) and only against a database whose name
ends in _test: a Kafka produce/consume on a temporary topic, and a write/read on a SQL Server temp table.
"""
import os
import shutil
import sys
import tempfile
import uuid

from _common import sql_connection_string

DB = os.getenv("MSSQL_DATABASE", "iot_capstone")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
WRITE_TESTS = os.getenv("SMOKE_WRITE_TESTS") == "1"

if WRITE_TESTS and not DB.endswith("_test"):
    sys.exit(f"Refusing to run write tests against '{DB}': only databases ending in _test are allowed.")

ok = True
tmp = tempfile.mkdtemp(prefix="capstone_smoke_")


def check(name, fn):
    global ok
    try:
        print(f"[ OK ] {name}: {fn()}")
    except Exception as exc:  # noqa: BLE001
        ok = False
        print(f"[FAIL] {name}: {exc}")


def kafka():
    from confluent_kafka.admin import AdminClient

    md = AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=10)
    return f"{len(md.brokers)} broker(s), {len(md.topics)} topic(s) (read only)"


def sqlserver():
    import pyodbc

    with pyodbc.connect(sql_connection_string("master"), timeout=10) as conn:
        version = conn.execute("SELECT @@VERSION").fetchone()[0].splitlines()[0]
        found = conn.execute("SELECT DB_ID(?)", DB).fetchone()[0] is not None
    if not found:
        raise RuntimeError(f"database '{DB}' does not exist (the init service creates it)")
    return f"{version}; database '{DB}' found (read only)"


def parquet():
    import pyarrow as pa
    import pyarrow.parquet as pq

    path = os.path.join(tmp, "pyarrow.parquet")
    pq.write_table(pa.table({"event_id": ["a", "b"], "value": [1.0, 2.0]}), path)
    return f"pyarrow wrote and read {pq.read_table(path).num_rows} rows in a temporary folder"


def spark():
    from pyspark.sql import SparkSession

    s = SparkSession.builder.master("local[2]").appName("smoke").getOrCreate()
    try:
        out = os.path.join(tmp, "spark_parquet")
        s.range(10).write.mode("overwrite").parquet(out)
        return f"Spark {s.version}, Parquet round-trip rows={s.read.parquet(out).count()} (temporary folder)"
    finally:
        s.stop()


def kafka_roundtrip():
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    topic = f"smoke.test.{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=20)
    try:
        producer = Producer({"bootstrap.servers": BOOTSTRAP})
        producer.produce(topic, b"ping")
        producer.flush(10)
        consumer = Consumer(
            {"bootstrap.servers": BOOTSTRAP, "group.id": f"smoke-{uuid.uuid4().hex[:8]}", "auto.offset.reset": "earliest"}
        )
        consumer.subscribe([topic])
        msg = None
        for _ in range(30):
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error():
                break
        consumer.close()
        if msg is None or msg.error():
            raise RuntimeError("no message was consumed from the temporary topic")
        return "produced and consumed 1 message on a temporary topic"
    finally:
        for fut in admin.delete_topics([topic]).values():
            try:
                fut.result(timeout=20)
            except Exception:  # noqa: BLE001
                pass


def sql_write():
    import pyodbc

    with pyodbc.connect(sql_connection_string(), timeout=10, autocommit=True) as conn:
        conn.execute("CREATE TABLE #smoke (id INT)")
        conn.execute("INSERT INTO #smoke VALUES (1)")
        n = conn.execute("SELECT COUNT(*) FROM #smoke").fetchone()[0]
    return f"temp table write/read ok ({n} row) in '{DB}'; nothing is kept"


try:
    check("Kafka", kafka)
    check("SQL Server", sqlserver)
    check("Parquet (pyarrow)", parquet)
    check("PySpark + Parquet", spark)
    if WRITE_TESTS:
        check("Kafka write test", kafka_roundtrip)
        check("SQL Server write test", sql_write)
    else:
        print("[skip] write tests (live-safe mode; they run only in the isolated check stack)")
finally:
    shutil.rmtree(tmp, ignore_errors=True)
sys.exit(0 if ok else 1)
