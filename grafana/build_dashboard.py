"""Builds grafana/dashboards/iot_pipeline.json. Run: python grafana/build_dashboard.py

The dashboard is generated so that every query stays in step with the tables in src/serving/sql
(tests/unit/test_dashboard.py checks it). The layout follows docs/design/06_dashboard_wireframes.md.
KPI thresholds are the Planning document's: freshness 15 s, latency median 5 s and 95th percentile 10 s,
throughput 500 events/s.
"""
import json
from pathlib import Path

DS = {"type": "mssql", "uid": "sqlserver"}
OUT = Path(__file__).resolve().parent / "dashboards" / "iot_pipeline.json"
LAST_MINUTE = "DATEADD(minute, -1, SYSUTCDATETIME())"
LAST_15 = "DATEADD(minute, -15, SYSUTCDATETIME())"

_ids = iter(range(1, 100))


def target(sql, fmt="table"):
    return {"datasource": DS, "refId": "A", "format": fmt, "rawQuery": True, "editorMode": "code", "rawSql": " ".join(sql.split())}


def thresholds(*steps):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in steps]}


def panel(kind, title, sql, x, y, w, h, fmt="table", unit=None, steps=None, description="", options=None, decimals=None):
    defaults = {"color": {"mode": "thresholds" if steps else "palette-classic"}}
    if unit:
        defaults["unit"] = unit
    if steps:
        defaults["thresholds"] = thresholds(*steps)
    if decimals is not None:
        defaults["decimals"] = decimals
    return {"id": next(_ids), "type": kind, "title": title, "description": description, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, fmt)],
            "fieldConfig": {"defaults": defaults, "overrides": []}, "options": options or {}}


def stat(title, sql, x, y, w, h, unit=None, steps=None, description="", decimals=None):
    return panel("stat", title, sql, x, y, w, h, unit=unit, steps=steps, description=description, decimals=decimals,
                 options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                          "colorMode": "background" if steps else "value", "graphMode": "none", "textMode": "value"})


def note(title, text, x, y, w, h):
    return {"id": next(_ids), "type": "text", "title": title, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "options": {"mode": "markdown", "content": text}}


def build():
    panels = [
        panel("bargauge", "Freshness per site (seconds since the newest stored event)", f"""
            SELECT s.site_id AS metric, DATEDIFF(second, MAX(f.served_ts), SYSUTCDATETIME()) AS value
            FROM dw.fact_sensor_reading f JOIN dw.dim_site s ON s.site_key = f.site_key
            WHERE f.served_ts >= DATEADD(hour, -1, SYSUTCDATETIME()) GROUP BY s.site_id ORDER BY s.site_id""",
              0, 0, 8, 7, unit="s", steps=[("green", None), ("red", 15)], description="KPI: at most 15 s per site",
              options={"orientation": "horizontal", "displayMode": "gradient", "reduceOptions": {"values": True, "calcs": [], "fields": "/^value$/"}}),
        stat("Throughput (events/s, last minute)", f"""
            SELECT COUNT(*) / 60.0 AS value FROM dw.fact_sensor_reading WHERE served_ts >= {LAST_MINUTE}""",
             8, 0, 4, 7, unit="short", decimals=0, steps=[("red", None), ("green", 500)], description="KPI: 500 events/s sustained"),
        stat("Latency median (s, last minute)", f"""
            SELECT DISTINCT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY lat) OVER () AS value
            FROM (SELECT DATEDIFF(millisecond, ingest_ts, served_ts) / 1000.0 AS lat FROM dw.fact_sensor_reading
                  WHERE served_ts >= {LAST_MINUTE}) x""",
             12, 0, 4, 7, unit="s", decimals=2, steps=[("green", None), ("red", 5)], description="KPI: median at most 5 s (Kafka ingest to stored)"),
        stat("Latency 95th percentile (s, last minute)", f"""
            SELECT DISTINCT PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY lat) OVER () AS value
            FROM (SELECT DATEDIFF(millisecond, ingest_ts, served_ts) / 1000.0 AS lat FROM dw.fact_sensor_reading
                  WHERE served_ts >= {LAST_MINUTE}) x""",
             16, 0, 4, 7, unit="s", decimals=2, steps=[("green", None), ("red", 10)], description="KPI: 95th percentile at most 10 s"),
        stat("Rejected share (last 15 min)", f"""
            SELECT 100.0 * dl.n / NULLIF(dl.n + fa.n, 0) AS value
            FROM (SELECT COUNT(*) AS n FROM ops.dlq_event WHERE received_ts >= {LAST_15}) dl,
                 (SELECT COUNT(*) AS n FROM dw.fact_sensor_reading WHERE served_ts >= {LAST_15}) fa""",
             20, 0, 4, 7, unit="percent", decimals=1, description="Share of messages sent to the dead-letter queue; compare with the injected share: about 2% by default (malformed + out of range)"),
        panel("timeseries", "Throughput (events/s)", """
            SELECT $__timeGroup(served_ts, '10s') AS time, COUNT(*) / 10.0 AS events_per_second
            FROM dw.fact_sensor_reading WHERE $__timeFilter(served_ts)
            GROUP BY $__timeGroup(served_ts, '10s') ORDER BY 1""", 0, 7, 12, 8, fmt="time_series", unit="short"),
        panel("timeseries", "Latency over time (s): average and maximum", """
            SELECT $__timeGroup(served_ts, '10s') AS time,
                   AVG(DATEDIFF(millisecond, ingest_ts, served_ts) / 1000.0) AS average_latency,
                   MAX(DATEDIFF(millisecond, ingest_ts, served_ts) / 1000.0) AS maximum_latency
            FROM dw.fact_sensor_reading WHERE $__timeFilter(served_ts)
            GROUP BY $__timeGroup(served_ts, '10s') ORDER BY 1""", 12, 7, 12, 8, fmt="time_series", unit="s"),
        panel("timeseries", "Average value by site (choose the sensor type above)", """
            SELECT a.window_start AS time, s.site_id AS metric, a.avg_value AS value
            FROM dw.agg_sensor_1min_site a
            JOIN dw.dim_site s ON s.site_key = a.site_key
            JOIN dw.dim_sensor_type t ON t.sensor_type_key = a.sensor_type_key
            WHERE $__timeFilter(a.window_start) AND t.sensor_type = '$sensor_type' ORDER BY 1""", 0, 15, 12, 8, fmt="time_series"),
        panel("timeseries", "Events per minute by site", """
            SELECT a.window_start AS time, s.site_id AS metric, SUM(a.reading_count) AS value
            FROM dw.agg_sensor_1min_site a JOIN dw.dim_site s ON s.site_key = a.site_key
            WHERE $__timeFilter(a.window_start) GROUP BY a.window_start, s.site_id ORDER BY 1""", 12, 15, 12, 8, fmt="time_series",
              options={"legend": {"displayMode": "list"}}),
        panel("bargauge", "Rejected events by reason (selected time range)", """
            SELECT reason_code AS metric, COUNT(*) AS value FROM ops.dlq_event
            WHERE $__timeFilter(received_ts) GROUP BY reason_code ORDER BY value DESC""", 0, 23, 12, 8,
              options={"orientation": "horizontal", "displayMode": "gradient", "reduceOptions": {"values": True, "calcs": [], "fields": "/^value$/"}}),
        stat("Late events and corrected windows (last 15 min)", f"""
            SELECT COUNT(*) AS value FROM dw.fact_sensor_reading WHERE is_late = 1 AND served_ts >= {LAST_15}""",
             12, 23, 6, 4, description="Valid events that arrived more than 2 minutes after they happened; they update the aggregates and set last_corrected_at"),
        stat("Windows corrected by late events (last 15 min)", f"""
            SELECT COUNT(*) AS value FROM dw.agg_sensor_1min_site WHERE last_corrected_at >= {LAST_15}""", 18, 23, 6, 4),
        stat("Consumer lag (seconds the oldest waiting message has waited)", """
            SELECT TOP 1 metric_value / 1000.0 AS value FROM ops.pipeline_metric
            WHERE metric_name = 'consumer_lag_ms' AND metric_ts >= DATEADD(minute, -1, SYSUTCDATETIME())
            ORDER BY metric_ts DESC""",
             12, 27, 4, 4, unit="s", decimals=1, steps=[("green", None), ("red", 5)],
             description="KPI: at most 5 s. Measured by the monitor service from the Kafka offsets the streaming job has committed. No data means the monitor is not running"),
        panel("bargauge", "Uptime per component (percent of expected checks that were healthy, last 2 hours)", """
            SELECT c.component AS metric,
                   100.0 * SUM(c.healthy) / NULLIF(DATEDIFF(minute, CASE WHEN MIN(c.minute_start) > DATEADD(hour, -2, SYSUTCDATETIME())
                       THEN MIN(c.minute_start) ELSE DATEADD(hour, -2, SYSUTCDATETIME()) END, SYSUTCDATETIME()) + 1, 0) AS value
            FROM (SELECT component, DATEADD(minute, DATEDIFF(minute, 0, checked_at), 0) AS minute_start, MIN(CAST(ok AS INT)) AS healthy
                  FROM ops.health_check WHERE checked_at >= DATEADD(hour, -2, SYSUTCDATETIME())
                  GROUP BY component, DATEADD(minute, DATEDIFF(minute, 0, checked_at), 0)) c
            GROUP BY c.component ORDER BY c.component""",
              16, 27, 8, 4, unit="percent", decimals=1, steps=[("red", None), ("green", 99)],
              description="KPI: 99 %. A minute counts as healthy when every check in it passed; minutes with no check count as down. Components: kafka, sql_server, streaming_job",
              options={"orientation": "horizontal", "displayMode": "gradient", "reduceOptions": {"values": True, "calcs": [], "fields": "/^value$/"}}),
        panel("table", "Latest rejected events",
              "SELECT TOP 20 received_ts AS [time], reason_code, reason_message, event_id FROM ops.dlq_event ORDER BY received_ts DESC",
              0, 31, 24, 9),
    ]
    return {
        "uid": "iot-pipeline", "title": "IoT Sensor Pipeline", "tags": ["iot", "pipeline"], "schemaVersion": 39, "version": 1,
        "editable": True, "refresh": "5s", "time": {"from": "now-15m", "to": "now"}, "timezone": "utc",
        "templating": {"list": [{
            "name": "sensor_type", "label": "Sensor type", "type": "query", "datasource": DS, "refresh": 1,
            "query": "SELECT sensor_type FROM dw.dim_sensor_type ORDER BY sensor_type",
            "current": {"selected": False, "text": "temperature", "value": "temperature"}, "includeAll": False, "multi": False}]},
        "panels": panels,
    }


if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(build(), indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote {OUT}")
