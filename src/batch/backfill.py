"""gold_backfill: bring SQL Server in line with the lake for a range of event dates (decisions D22, D29).

The lake (clean + late) is the complete record of valid events. Replaying it through the same idempotent
writer the streaming job uses inserts only the events SQL Server does not have yet and adds only those to the
1-minute aggregates. So the job is safe to run at any time and any number of times; late events that
arrived after their window closed are brought into the aggregates by exactly this path.
"""
import os
from datetime import date, timedelta

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.streaming.pipeline import TIME_TEXT

COLUMNS = ["event_id", "device_id", "event_ts", "ingest_ts", "value"]


def read_lake_events(spark, lake, start: date, end: date):
    """Valid events of the date range from clean and late, one row per event_id (clean wins)."""
    frames = []
    for layer, late in (("clean", False), ("late", True)):
        path = lake / layer / "sensor_events"
        if os.path.isdir(path):
            frame = spark.read.parquet(str(path)).filter(
                (F.col("event_date") >= F.lit(start.isoformat()).cast("date"))
                & (F.col("event_date") <= F.lit(end.isoformat()).cast("date")))
            frames.append(frame.select(*COLUMNS).withColumn("is_late", F.lit(late)))
    if not frames:
        schema = "event_id string, device_id string, event_ts timestamp, ingest_ts timestamp, value double, is_late boolean"
        return spark.createDataFrame([], schema)
    both = frames[0] if len(frames) == 1 else frames[0].unionByName(frames[1])
    ranked = both.withColumn("_rn", F.row_number().over(Window.partitionBy("event_id").orderBy(F.col("is_late").cast("int"))))
    return ranked.filter(F.col("_rn") == 1).drop("_rn")


def replay(events, writer, chunk_size=5000):
    """Send the events to the writer in chunks. Returns {'staged': n, 'inserted': n}."""
    prepared = events.select(
        "event_id", "device_id", F.date_format("event_ts", TIME_TEXT), F.date_format("ingest_ts", TIME_TEXT),
        F.col("value"), F.col("is_late").cast("int"))
    totals = {"staged": 0, "inserted": 0}
    chunk = []

    def flush():
        if chunk:
            result = writer.write_facts(list(chunk))
            totals["staged"] += result["staged"]
            totals["inserted"] += result["inserted"]
            chunk.clear()

    for row in prepared.toLocalIterator():
        chunk.append(tuple(row))
        if len(chunk) >= chunk_size:
            flush()
    flush()
    return totals


FACT_COUNT = ("SELECT COUNT(*), COALESCE(SUM(CAST(value AS FLOAT)), 0) FROM dw.fact_sensor_reading "
              "WHERE event_ts >= ? AND event_ts < ?")


def verify(conn, events, start: date, end: date):
    """Compare the lake with SQL Server for the range. Returns the numbers and whether they match."""
    lake_count, lake_sum = events.agg(F.count("*"), F.coalesce(F.sum("value"), F.lit(0.0))).first()
    cursor = conn.cursor()
    sql_count, sql_sum = cursor.execute(FACT_COUNT, start.isoformat(), (end + timedelta(days=1)).isoformat()).fetchone()
    return {"lake_events": int(lake_count), "sql_events": int(sql_count),
            "lake_sum": round(float(lake_sum), 3), "sql_sum": round(float(sql_sum), 3),
            "match": int(lake_count) == int(sql_count) and abs(float(lake_sum) - float(sql_sum)) < 0.01 * max(1, int(lake_count))}
