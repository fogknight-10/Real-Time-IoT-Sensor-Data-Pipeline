"""Great Expectations checks on the stored clean and late Parquet layers (decision D03) and on SQL Server.

Every check becomes one row for ops.dq_result: suite, target, success, failed and evaluated expectations.
"""
from datetime import datetime, timezone

import great_expectations as gx
import great_expectations.expectations as gxe
import pandas as pd

from src.common.reference import Reference

UUID = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
LAKE_COLUMNS = ["event_id", "device_id", "site_id", "sensor_type", "value", "unit", "event_ts", "ingest_ts"]
FUTURE_TOLERANCE = pd.Timedelta(seconds=5)


def lake_expectations(reference: Reference, *, unique_ids=True):
    """The expectations for one layer, built from the reference data."""
    expectations = [gxe.ExpectColumnValuesToNotBeNull(column=c) for c in LAKE_COLUMNS]
    if unique_ids:
        expectations.append(gxe.ExpectColumnValuesToBeUnique(column="event_id"))
    expectations += [
        gxe.ExpectColumnValuesToMatchRegex(column="event_id", regex=UUID),
        gxe.ExpectColumnValuesToBeInSet(column="sensor_type", value_set=list(reference.sensor_types)),
        gxe.ExpectColumnValuesToBeInSet(column="device_id", value_set=list(reference.active_devices())),
        gxe.ExpectColumnValuesToBeInSet(column="site_id", value_set=list(reference.sites)),
    ]
    for sensor in reference.sensor_types.values():
        condition = {"row_condition": f'sensor_type=="{sensor.name}"', "condition_parser": "pandas"}
        expectations.append(gxe.ExpectColumnValuesToBeInSet(column="unit", value_set=[sensor.unit], **condition))
        expectations.append(gxe.ExpectColumnValuesToBeBetween(
            column="value", min_value=sensor.min_value, max_value=sensor.max_value, **condition))
    return expectations


def run_expectations(frame: pd.DataFrame, expectations):
    context = gx.get_context(mode="ephemeral")
    asset = context.data_sources.add_pandas("lake").add_dataframe_asset("layer")
    batch = asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": frame})
    return [batch.validate(e) for e in expectations]


def custom_checks(frame: pd.DataFrame, reference: Reference):
    """Checks that compare two columns or a row with the reference data. Returns (name, bad rows, rows)."""
    devices = reference.active_devices()
    expected_site = frame["device_id"].map(lambda d: devices[d].site_id if d in devices else None)
    expected_type = frame["device_id"].map(lambda d: devices[d].sensor_type if d in devices else None)
    ahead = pd.to_datetime(frame["event_ts"]) - pd.to_datetime(frame["ingest_ts"])
    return [
        ("each event has the site of its device", int((frame["site_id"] != expected_site).sum()), len(frame)),
        ("each event has the sensor type of its device", int((frame["sensor_type"] != expected_type).sum()), len(frame)),
        ("no event is more than 5 s ahead of its Kafka ingest time", int((ahead > FUTURE_TOLERANCE).sum()), len(frame)),
    ]


def check_layer(frame: pd.DataFrame, reference: Reference, target: str, *, unique_ids=True):
    """Run all checks on one layer; returns one result row for ops.dq_result."""
    if frame.empty:
        return {"suite_name": "lake_layer", "target": target, "success": True, "failed_expectations": 0,
                "evaluated_expectations": 0, "note": "no rows to check"}
    results = run_expectations(frame, lake_expectations(reference, unique_ids=unique_ids))
    failed = sum(1 for r in results if not r.success)
    custom = custom_checks(frame, reference)
    failed += sum(1 for _name, bad, _n in custom if bad)
    return {"suite_name": "lake_layer", "target": target, "success": failed == 0, "failed_expectations": failed,
            "evaluated_expectations": len(results) + len(custom)}


# ---- SQL Server checks: each query returns the number of violations (0 = good)
SQL_CHECKS = {
    "every fact has a device, site and sensor type": (
        "SELECT COUNT(*) FROM dw.fact_sensor_reading f WHERE NOT EXISTS (SELECT 1 FROM dw.dim_device d WHERE d.device_key = f.device_key "
        "AND d.site_key = f.site_key AND d.sensor_type_key = f.sensor_type_key)"),
    "site aggregates add up to the facts": (
        "SELECT COUNT(*) FROM (SELECT CAST(DATEADD(minute, DATEDIFF(minute, 0, event_ts), 0) AS DATETIME2(0)) AS w, site_key, sensor_type_key, "
        "COUNT(*) AS n FROM dw.fact_sensor_reading GROUP BY CAST(DATEADD(minute, DATEDIFF(minute, 0, event_ts), 0) AS DATETIME2(0)), "
        "site_key, sensor_type_key) f LEFT JOIN dw.agg_sensor_1min_site a ON a.window_start = f.w AND a.site_key = f.site_key "
        "AND a.sensor_type_key = f.sensor_type_key WHERE a.reading_count IS NULL OR a.reading_count <> f.n"),
    "device aggregates add up to the facts": (
        "SELECT COUNT(*) FROM (SELECT CAST(DATEADD(minute, DATEDIFF(minute, 0, event_ts), 0) AS DATETIME2(0)) AS w, device_key, "
        "COUNT(*) AS n FROM dw.fact_sensor_reading GROUP BY CAST(DATEADD(minute, DATEDIFF(minute, 0, event_ts), 0) AS DATETIME2(0)), "
        "device_key) f LEFT JOIN dw.agg_sensor_1min_device a ON a.window_start = f.w AND a.device_key = f.device_key "
        "WHERE a.reading_count IS NULL OR a.reading_count <> f.n"),
    "no fact is served before it was ingested": "SELECT COUNT(*) FROM dw.fact_sensor_reading WHERE served_ts < ingest_ts",
    "every dead letter has a known reason": (
        "SELECT COUNT(*) FROM ops.dlq_event d WHERE NOT EXISTS (SELECT 1 FROM ops.reason_code r WHERE r.reason_code = d.reason_code)"),
}


def check_sql(conn):
    """Run the SQL checks; returns one result row."""
    cursor = conn.cursor()
    failed = 0
    for sql in SQL_CHECKS.values():
        if cursor.execute(sql).fetchone()[0]:
            failed += 1
    return {"suite_name": "sql_tables", "target": "dw and ops", "success": failed == 0, "failed_expectations": failed,
            "evaluated_expectations": len(SQL_CHECKS)}


INSERT_RESULT = ("INSERT INTO ops.dq_result (suite_name, target, success, failed_expectations, evaluated_expectations, evaluated_at) "
                 "VALUES (?, ?, ?, ?, ?, SYSUTCDATETIME())")


def write_results(conn, rows):
    cursor = conn.cursor()
    for r in rows:
        cursor.execute(INSERT_RESULT, r["suite_name"], r["target"], int(r["success"]), r["failed_expectations"], r["evaluated_expectations"])
