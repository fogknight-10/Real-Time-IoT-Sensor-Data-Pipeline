"""The reconciliation script against a small hand-made lake."""
import importlib.util
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pytest
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
spec = importlib.util.spec_from_file_location("reconcile_run", ROOT / "scripts" / "reconcile_run.py")
reconcile_run = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reconcile_run)

START = datetime(2026, 11, 2, 10, 0, tzinfo=timezone.utc)


def write(lake, layer, partition, **columns):
    folder = lake / layer / "sensor_events" / partition
    folder.mkdir(parents=True)
    pq.write_table(pa.table(columns), folder / "part-0.parquet")


def manifest():
    return {
        "run_id": "r1", "events_queued": 10, "events_not_delivered": 0,
        "started_at": "2026-11-02T10:00:00.000Z", "ended_at": "2026-11-02T10:05:00.000Z",
        "expected_after_pipeline": {
            "dlq_by_reason_code": {"OUT_OF_RANGE": 2, "BAD_TIMESTAMP": 1}, "dlq_total": 3,
            "late_events": 1, "duplicates_dropped": 1, "valid_unique_events": 5, "extra_fields_dropped": 2},
    }


CONTRACT = {"event_id": "a", "device_id": "d", "site_id": "S01", "sensor_type": "co2", "value": 1.0,
            "unit": "ppm", "event_ts": "2026-11-02T10:01:00.000Z"}


def raw_payloads(extra_count, plain_count=3):
    import json
    return ([json.dumps({**CONTRACT, "firmware": "sim-1.0"}) for _ in range(extra_count)]
            + [json.dumps(CONTRACT) for _ in range(plain_count)] + ["{not json"])


def lake_with(tmp_path, dlq_codes, clean_ids, late_ids, extra=2):
    stamp = START + timedelta(minutes=1)
    payloads = raw_payloads(extra)
    write(tmp_path, "raw", "ingest_date=2026-11-02", raw_payload=payloads, ingest_ts=[stamp] * len(payloads))
    write(tmp_path, "dlq", "received_date=2026-11-02", reason_code=dlq_codes, received_ts=[stamp] * len(dlq_codes))
    write(tmp_path, "clean", "event_date=2026-11-02", event_id=clean_ids, ingest_ts=[stamp] * len(clean_ids))
    write(tmp_path, "late", "event_date=2026-11-02", event_id=late_ids, ingest_ts=[stamp] * len(late_ids))
    return tmp_path


def test_everything_matches(tmp_path):
    lake = lake_with(tmp_path, ["OUT_OF_RANGE", "OUT_OF_RANGE", "BAD_TIMESTAMP"], ["a", "b", "c", "d"], ["e"])
    assert all(ok for *_x, ok in reconcile_run.reconcile(manifest(), lake))


def test_a_missing_dlq_record_is_reported(tmp_path):
    lake = lake_with(tmp_path, ["OUT_OF_RANGE", "BAD_TIMESTAMP"], ["a", "b", "c", "d"], ["e"])
    failed = {name for name, _w, _g, ok in reconcile_run.reconcile(manifest(), lake) if not ok}
    assert failed == {"DLQ OUT_OF_RANGE", "DLQ total"}


def test_a_duplicate_that_reached_clean_is_reported(tmp_path):
    lake = lake_with(tmp_path, ["OUT_OF_RANGE", "OUT_OF_RANGE", "BAD_TIMESTAMP"], ["a", "b", "c", "c"], ["e"])
    failed = {name for name, _w, _g, ok in reconcile_run.reconcile(manifest(), lake) if not ok}
    assert "duplicate event_ids in clean" in failed and "valid unique events (clean + late)" in failed


def test_rows_outside_the_run_window_are_ignored(tmp_path):
    lake = lake_with(tmp_path, ["OUT_OF_RANGE", "OUT_OF_RANGE", "BAD_TIMESTAMP"], ["a", "b", "c", "d"], ["e"])
    old = START - timedelta(days=3)
    write(lake, "dlq", "received_date=2026-10-30", reason_code=["UNIT_MISMATCH"], received_ts=[old])
    assert all(ok for *_x, ok in reconcile_run.reconcile(manifest(), lake))


def only_spark_metadata(lake):
    for layer in ("dlq", "clean", "late"):
        folder = lake / layer / "sensor_events" / "_spark_metadata"
        folder.mkdir(parents=True)
        (folder / "0").write_text("v1\n", encoding="utf-8")


def test_a_lake_that_holds_only_spark_metadata_fails_the_checks_instead_of_crashing(tmp_path):
    """First-run finding: the job never ran, every layer had only _spark_metadata, and reconcile raised KeyError."""
    only_spark_metadata(tmp_path)
    rows = {name: (want, got, ok) for name, want, got, ok in reconcile_run.reconcile(manifest(), tmp_path)}
    assert rows["DLQ total"] == (3, 0, False)
    assert rows["late events"] == (1, 0, False)
    assert rows["valid unique events (clean + late)"] == (5, 0, False)
    assert rows["DLQ OUT_OF_RANGE"][1] == 0 and not any(ok for _w, _g, ok in rows.values() if _w)


def test_help_prints_usage_and_does_not_read_a_manifest(capsys, monkeypatch):
    import pytest
    monkeypatch.setattr(sys, "argv", ["reconcile_run.py", "--help"])
    with pytest.raises(SystemExit) as stop:
        reconcile_run.main()
    assert stop.value.code == 0
    out = capsys.readouterr().out
    assert "usage" in out.lower() and "manifest" in out


def test_a_missing_manifest_is_still_a_plain_error(monkeypatch, tmp_path):
    import pytest
    from src.common.errors import ConfigError
    monkeypatch.setattr(sys, "argv", ["reconcile_run.py", str(tmp_path / "nope.json")])
    with pytest.raises(ConfigError) as err:
        reconcile_run.main()
    assert err.value.code == "E-CFG-002"
    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["reconcile_run.py", str(bad)])
    with pytest.raises(ConfigError) as err:
        reconcile_run.main()
    assert err.value.code == "E-CFG-003"


def test_extra_fields_row_passes_on_a_matching_lake_and_fails_when_the_count_is_off(tmp_path):
    good = {name: ok for name, _w, _g, ok in reconcile_run.reconcile(
        manifest(), lake_with(tmp_path / "a", ["OUT_OF_RANGE", "OUT_OF_RANGE", "BAD_TIMESTAMP"], ["a", "b", "c", "d"], ["e"]))}
    assert good["extra fields dropped"] is True
    bad = {name: (want, got, ok) for name, want, got, ok in reconcile_run.reconcile(
        manifest(), lake_with(tmp_path / "b", ["OUT_OF_RANGE", "OUT_OF_RANGE", "BAD_TIMESTAMP"], ["a", "b", "c", "d"], ["e"], extra=1))}
    assert bad["extra fields dropped"] == (2, 1, False)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[1]").appName("extra").config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield session
    session.stop()


def test_extra_field_rule_is_one_shared_function_for_python_and_spark(spark):
    from src.data_quality.extra_fields import extra_field_condition, has_extra_field
    payloads = raw_payloads(2) + ["[1, 2]", "null", '{"event_id": "x", "value": null}']
    expected = [has_extra_field(p) for p in payloads]
    assert expected == [True, True, False, False, False, False, False, False, False]
    frame = spark.createDataFrame([(p,) for p in payloads], ["raw_payload"])
    got = [row[0] for row in frame.select(extra_field_condition("raw_payload")).collect()]
    assert [bool(g) for g in got] == expected


# ---- first real run: Spark writes timestamps WITHOUT a time zone (timestamp[ns]); the manifest times are UTC
def lake_with_naive_timestamps(tmp_path, unit="ns"):
    import json
    inside = datetime(2026, 11, 2, 10, 1, 0)           # no tzinfo, like the lake
    outside = datetime(2026, 11, 1, 9, 0, 0)

    def col(values):
        return pa.array(values, type=pa.timestamp(unit))

    write(tmp_path, "dlq", "received_date=2026-11-02", reason_code=["OUT_OF_RANGE", "OUT_OF_RANGE", "BAD_TIMESTAMP", "OUT_OF_RANGE"],
          received_ts=col([inside, inside, inside, outside]))
    write(tmp_path, "clean", "event_date=2026-11-02", event_id=list("abcdz"), ingest_ts=col([inside] * 4 + [outside]))
    write(tmp_path, "late", "event_date=2026-11-02", event_id=["e"], ingest_ts=col([inside]))
    payloads = raw_payloads(2)
    write(tmp_path, "raw", "ingest_date=2026-11-02", raw_payload=payloads, ingest_ts=col([inside] * len(payloads)))
    return tmp_path


@pytest.mark.parametrize("unit", ["ns", "us", "ms"])
def test_reconcile_works_on_a_lake_whose_timestamps_have_no_time_zone(tmp_path, unit):
    lake = lake_with_naive_timestamps(tmp_path, unit)
    assert pq.read_table(next((lake / "dlq").rglob("*.parquet")))["received_ts"].type.tz is None
    rows = reconcile_run.reconcile(manifest(), lake)          # used to raise ArrowNotImplementedError
    result = {name: ok for name, _w, _g, ok in rows}
    assert result and all(result.values()), rows              # the row outside the window is left out


def test_the_window_bound_follows_the_column_type_and_keeps_the_boundaries():
    from datetime import timezone
    start = datetime(2026, 11, 2, 10, 0, 0, tzinfo=timezone.utc)
    naive = reconcile_run._bound(start, pa.timestamp("ns"))
    assert naive.type == pa.timestamp("ns") and naive.as_py() == datetime(2026, 11, 2, 10, 0, 0)
    aware = reconcile_run._bound(start, pa.timestamp("us", tz="UTC"))
    assert aware.type == pa.timestamp("us", tz="UTC") and aware.as_py() == start
    table = pa.table({"t": pa.array([datetime(2026, 11, 2, 9, 59, 59), datetime(2026, 11, 2, 10, 0, 0), datetime(2026, 11, 2, 10, 5, 0), datetime(2026, 11, 2, 10, 5, 1)], type=pa.timestamp("ns"))})
    kept = reconcile_run._window(table, "t", start, datetime(2026, 11, 2, 10, 5, 0, tzinfo=timezone.utc))
    assert kept.num_rows == 2
    assert reconcile_run._window(None, "t", start, start) is None
