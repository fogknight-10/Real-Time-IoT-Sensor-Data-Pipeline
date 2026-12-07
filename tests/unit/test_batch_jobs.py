"""Backfill, daily counters and data quality checks, on a small hand-made lake."""
import json
from datetime import date, datetime, timezone

import pandas as pd
import pytest
from pyspark.sql import SparkSession

from src.batch.backfill import read_lake_events, replay, verify
from src.batch.metrics import compute_metrics, write_metrics
from src.common.reference import default_reference
from src.data_quality.lake_checks import SQL_CHECKS, check_layer, check_sql, custom_checks, write_results

REFERENCE = default_reference()
DAY = date(2026, 12, 4)
UTC = timezone.utc
A, B, C, D = (f"{n}{n}{n}{n}{n}{n}{n}{n}-0000-4000-8000-000000000000" for n in "abcd")


def ts(minute, second=0):
    return datetime(2026, 12, 4, 10, minute, second, tzinfo=UTC)


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").appName("batch").config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    schema = ("event_id string, device_id string, site_id string, sensor_type string, value double, unit string, "
              "event_ts timestamp, ingest_ts timestamp")
    clean = [(A, "S01H01", "S01", "humidity", 45.0, "%", ts(0, 1), ts(0, 2)),
             (B, "S01C01", "S01", "co2", 650.0, "ppm", ts(0, 3), ts(0, 4)),
             (C, "S01T01", "S01", "temperature", 21.5, "\u00b0C", ts(1, 1), ts(1, 2))]
    late = [(C, "S01T01", "S01", "temperature", 21.5, "\u00b0C", ts(1, 1), ts(5, 0)),     # also in clean: clean wins
            (D, "S01H01", "S01", "humidity", 50.0, "%", ts(0, 30), ts(4, 0))]
    for name, rows in (("clean", clean), ("late", late)):
        df = spark.createDataFrame(rows, schema).selectExpr("*", "to_date(event_ts) AS event_date")
        df.write.partitionBy("event_date").parquet(str(root / name / "sensor_events"))
    good = json.dumps({"event_id": A, "device_id": "S01H01", "site_id": "S01", "sensor_type": "humidity", "value": 45.0, "unit": "%", "event_ts": "x"})
    extra = json.dumps({"event_id": B, "device_id": "S01C01", "site_id": "S01", "sensor_type": "co2", "value": 650, "unit": "ppm", "event_ts": "x", "firmware": "1.2"})
    raw = [(p, "t", 0, i, ts(0, i), ) for i, p in enumerate([good, good, extra, extra, good, good, "{bad", good])]
    raw_df = spark.createDataFrame(raw, "raw_payload string, kafka_topic string, kafka_partition int, kafka_offset long, ingest_ts timestamp")
    raw_df.selectExpr("*", "to_date(ingest_ts) AS ingest_date").write.partitionBy("ingest_date").parquet(str(root / "raw" / "sensor_events"))
    dlq = [("OUT_OF_RANGE", "m", A, "{}", False, 0, 100, ts(2)), ("INVALID_JSON", "m", None, "{bad", False, 0, 101, ts(2))]
    dlq_df = spark.createDataFrame(dlq, "reason_code string, reason_message string, event_id string, raw_payload string, "
                                        "payload_truncated boolean, kafka_partition int, kafka_offset long, received_ts timestamp")
    dlq_df.selectExpr("*", "to_date(received_ts) AS received_date").write.partitionBy("received_date").parquet(str(root / "dlq" / "sensor_events"))
    return root


class Recorder:
    def __init__(self): self.chunks = []
    def write_facts(self, rows):
        self.chunks.append(list(rows))
        return {"staged": len(rows), "inserted": len(rows)}


def test_the_lake_is_read_as_one_row_per_event_and_clean_wins(spark, lake):
    events = read_lake_events(spark, lake, DAY, DAY)
    rows = {r["event_id"]: r for r in events.collect()}
    assert set(rows) == {A, B, C, D} and rows[C]["is_late"] is False and rows[D]["is_late"] is True


def test_other_dates_are_not_read(spark, lake):
    assert read_lake_events(spark, lake, date(2026, 12, 5), date(2026, 12, 6)).count() == 0


def test_a_missing_layer_gives_an_empty_result_not_an_error(spark, tmp_path):
    assert read_lake_events(spark, tmp_path, DAY, DAY).count() == 0


def test_replay_sends_utc_text_rows_in_chunks_and_adds_up(spark, lake):
    recorder = Recorder()
    totals = replay(read_lake_events(spark, lake, DAY, DAY), recorder, chunk_size=3)
    assert [len(c) for c in recorder.chunks] == [3, 1] and totals == {"staged": 4, "inserted": 4}
    row = recorder.chunks[0][0]
    assert len(row) == 6 and row[2].startswith("2026-12-04 10:") and row[5] in (0, 1)


class FakeConn:
    def __init__(self, answer=(0,)): self.answer, self.executed = answer, []
    def cursor(self): return self
    def execute(self, sql, *params):
        self.executed.append((sql, params)); return self
    def fetchone(self): return self.answer


def test_verify_reports_a_match_and_a_mismatch(spark, lake):
    events = read_lake_events(spark, lake, DAY, DAY)
    lake_sum = 45.0 + 650.0 + 21.5 + 50.0
    ok = verify(FakeConn((4, lake_sum)), events, DAY, DAY)
    bad = verify(FakeConn((3, lake_sum - 50)), events, DAY, DAY)
    assert ok["match"] is True and ok["lake_events"] == 4
    assert bad["match"] is False and bad["sql_events"] == 3


def test_daily_counters(spark, lake):
    metrics = compute_metrics(spark, lake, DAY)
    assert metrics == {"raw_rows": 8, "valid_rows": 5, "late_events": 2, "dlq_rows": 2,
                       "duplicates_dropped": 8 - 3 - 2 - 2, "extra_fields_dropped": 2}
    conn = FakeConn()
    write_metrics(conn, metrics, DAY)
    assert len(conn.executed) == 6 and conn.executed[0][1][2] == "2026-12-04"


# ---------------------------------------------------------------- data quality

def good_frame():
    return pd.DataFrame({
        "event_id": [A, B, C], "device_id": ["S01H01", "S01C01", "S01T01"], "site_id": ["S01"] * 3,
        "sensor_type": ["humidity", "co2", "temperature"], "value": [45.0, 650.0, 21.5], "unit": ["%", "ppm", "\u00b0C"],
        "event_ts": pd.to_datetime([ts(0, 1), ts(0, 3), ts(1, 1)]), "ingest_ts": pd.to_datetime([ts(0, 2), ts(0, 4), ts(1, 2)])})


def test_a_good_layer_passes_every_check():
    result = check_layer(good_frame(), REFERENCE, "clean 2026-12-04")
    assert result["success"] is True and result["failed_expectations"] == 0 and result["evaluated_expectations"] > 15


def test_every_kind_of_damage_is_found():
    frame = good_frame()
    frame.loc[0, "value"] = 500.0                  # humidity out of range
    frame.loc[1, "unit"] = "W"                      # unit does not match co2
    frame.loc[2, "event_id"] = A                    # duplicate id
    frame.loc[2, "site_id"] = "S02"                 # wrong site for the device
    frame.loc[1, "ingest_ts"] = frame.loc[1, "event_ts"] - pd.Timedelta(seconds=30)   # event 30 s ahead of ingest
    result = check_layer(frame, REFERENCE, "clean")
    assert result["success"] is False and result["failed_expectations"] >= 5
    names = {name for name, bad, _ in custom_checks(frame, REFERENCE) if bad}
    assert {"each event has the site of its device", "no event is more than 5 s ahead of its Kafka ingest time"} <= names


def test_an_empty_layer_is_reported_not_crashed():
    assert check_layer(good_frame().iloc[0:0], REFERENCE, "late")["evaluated_expectations"] == 0


def test_sql_checks_pass_with_no_violations_and_fail_with_one():
    assert check_sql(FakeConn((0,)))["success"] is True
    result = check_sql(FakeConn((2,)))
    assert result["success"] is False and result["failed_expectations"] == len(SQL_CHECKS)


def test_results_are_written_to_the_quality_table():
    conn = FakeConn()
    write_results(conn, [check_sql(FakeConn((0,)))])
    assert "ops.dq_result" in conn.executed[0][0] and conn.executed[0][1][2] == 1
