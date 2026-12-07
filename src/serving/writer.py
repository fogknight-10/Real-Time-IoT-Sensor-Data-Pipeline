"""Write micro-batches to SQL Server (decision D29).

One transaction per batch, on a fresh connection:
  1. stage the rows in a temporary table,
  2. insert the facts that are not in the fact table yet, keeping the inserted rows (OUTPUT),
  3. add ONLY those rows to the 1-minute site and device aggregates.

Because step 2 skips events that already exist and step 3 counts only what step 2 inserted, running the
same batch twice (a Spark retry) changes nothing. served_ts is set by SQL Server when the row is inserted.
"""

import logging
import time

from src.common.errors import ConfigError

log = logging.getLogger("serving")

FACT_COLUMNS = ("event_id", "device_id", "event_ts", "ingest_ts", "value", "is_late")
DLQ_COLUMNS = ("reason_code", "reason_message", "event_id", "raw_payload", "payload_truncated",
               "kafka_partition", "kafka_offset", "received_ts")

_TRANSIENT_STATES = {"40001", "HYT00", "HYT01", "08S01", "08001", "08004"}


def is_transient(exc) -> bool:
    """Deadlocks, timeouts and dropped connections are worth retrying; everything else is not."""
    state = str(exc.args[0]) if getattr(exc, "args", None) else ""
    return state in _TRANSIENT_STATES


STAGE_FACTS = ("CREATE TABLE #stage_fact (event_id VARCHAR(40) NOT NULL, device_id VARCHAR(20) NOT NULL, "
               "event_ts VARCHAR(30) NOT NULL, ingest_ts VARCHAR(30) NOT NULL, value FLOAT NOT NULL, is_late BIT NOT NULL)")
LOAD_STAGE_FACTS = ("INSERT INTO #stage_fact (event_id, device_id, event_ts, ingest_ts, value, is_late) "
                    "VALUES (?, ?, ?, ?, ?, ?)")
NEW_FACTS = ("CREATE TABLE #new_fact (device_key INT NOT NULL, site_key INT NOT NULL, sensor_type_key INT NOT NULL, "
             "event_ts DATETIME2(3) NOT NULL, value DECIMAL(12,3) NOT NULL, is_late BIT NOT NULL)")
MISSING_DEVICES = ("SELECT TOP 5 s.device_id FROM #stage_fact s "
                   "WHERE NOT EXISTS (SELECT 1 FROM dw.dim_device d WHERE d.device_id = s.device_id)")
INSERT_FACTS = """
;WITH ranked AS (
    SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.event_id ORDER BY s.is_late, s.ingest_ts) AS rn
    FROM #stage_fact s
)
INSERT INTO dw.fact_sensor_reading (event_id, device_key, site_key, sensor_type_key, event_ts, ingest_ts, value, is_late)
-- the OUTPUT list has the same columns, in the same order, as #new_fact
OUTPUT inserted.device_key, inserted.site_key, inserted.sensor_type_key, inserted.event_ts, inserted.value, inserted.is_late
INTO #new_fact
SELECT CAST(r.event_id AS UNIQUEIDENTIFIER), d.device_key, d.site_key, d.sensor_type_key,
       CAST(r.event_ts AS DATETIME2(3)), CAST(r.ingest_ts AS DATETIME2(3)), CAST(r.value AS DECIMAL(12,3)), r.is_late
FROM ranked r
JOIN dw.dim_device d ON d.device_id = r.device_id
WHERE r.rn = 1
  AND NOT EXISTS (SELECT 1 FROM dw.fact_sensor_reading f WHERE f.event_id = CAST(r.event_id AS UNIQUEIDENTIFIER))
"""
COUNT_NEW = "SELECT COUNT(*) FROM #new_fact"

_WINDOW = "CAST(DATEADD(minute, DATEDIFF(minute, 0, event_ts), 0) AS DATETIME2(0))"

AGG_SITE_STAGE = f"""
SELECT {_WINDOW} AS window_start, site_key, sensor_type_key,
       COUNT(*) AS cnt, SUM(value) AS sm, MIN(value) AS mn, MAX(value) AS mx, MAX(CAST(is_late AS INT)) AS any_late
INTO #agg_site
FROM #new_fact
GROUP BY {_WINDOW}, site_key, sensor_type_key
"""
AGG_SITE_UPDATE = """
UPDATE a SET a.reading_count = a.reading_count + g.cnt,
             a.sum_value = a.sum_value + g.sm,
             a.min_value = CASE WHEN g.mn < a.min_value THEN g.mn ELSE a.min_value END,
             a.max_value = CASE WHEN g.mx > a.max_value THEN g.mx ELSE a.max_value END,
             a.last_corrected_at = CASE WHEN g.any_late = 1 THEN SYSUTCDATETIME() ELSE a.last_corrected_at END
FROM dw.agg_sensor_1min_site a WITH (UPDLOCK, HOLDLOCK)
JOIN #agg_site g ON g.window_start = a.window_start AND g.site_key = a.site_key AND g.sensor_type_key = a.sensor_type_key
"""
AGG_SITE_INSERT = """
INSERT INTO dw.agg_sensor_1min_site (window_start, site_key, sensor_type_key, window_end, reading_count,
                                     sum_value, min_value, max_value, last_corrected_at)
SELECT g.window_start, g.site_key, g.sensor_type_key, DATEADD(minute, 1, g.window_start), g.cnt, g.sm, g.mn, g.mx,
       CASE WHEN g.any_late = 1 THEN SYSUTCDATETIME() ELSE NULL END
FROM #agg_site g
WHERE NOT EXISTS (SELECT 1 FROM dw.agg_sensor_1min_site a
                  WHERE a.window_start = g.window_start AND a.site_key = g.site_key
                    AND a.sensor_type_key = g.sensor_type_key)
"""
AGG_DEVICE_STAGE = f"""
SELECT {_WINDOW} AS window_start, device_key,
       COUNT(*) AS cnt, SUM(value) AS sm, MIN(value) AS mn, MAX(value) AS mx, MAX(CAST(is_late AS INT)) AS any_late
INTO #agg_device
FROM #new_fact
GROUP BY {_WINDOW}, device_key
"""
AGG_DEVICE_UPDATE = """
UPDATE a SET a.reading_count = a.reading_count + g.cnt,
             a.sum_value = a.sum_value + g.sm,
             a.min_value = CASE WHEN g.mn < a.min_value THEN g.mn ELSE a.min_value END,
             a.max_value = CASE WHEN g.mx > a.max_value THEN g.mx ELSE a.max_value END,
             a.last_corrected_at = CASE WHEN g.any_late = 1 THEN SYSUTCDATETIME() ELSE a.last_corrected_at END
FROM dw.agg_sensor_1min_device a WITH (UPDLOCK, HOLDLOCK)
JOIN #agg_device g ON g.window_start = a.window_start AND g.device_key = a.device_key
"""
AGG_DEVICE_INSERT = """
INSERT INTO dw.agg_sensor_1min_device (window_start, device_key, window_end, reading_count,
                                       sum_value, min_value, max_value, last_corrected_at)
SELECT g.window_start, g.device_key, DATEADD(minute, 1, g.window_start), g.cnt, g.sm, g.mn, g.mx,
       CASE WHEN g.any_late = 1 THEN SYSUTCDATETIME() ELSE NULL END
FROM #agg_device g
WHERE NOT EXISTS (SELECT 1 FROM dw.agg_sensor_1min_device a
                  WHERE a.window_start = g.window_start AND a.device_key = g.device_key)
"""

STAGE_DLQ = ("CREATE TABLE #stage_dlq (reason_code VARCHAR(40) NOT NULL, reason_message NVARCHAR(200) NULL, "
             "event_id VARCHAR(64) NULL, raw_payload NVARCHAR(MAX) NULL, payload_truncated BIT NOT NULL, "
             "kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, received_ts VARCHAR(30) NOT NULL)")
LOAD_STAGE_DLQ = ("INSERT INTO #stage_dlq (reason_code, reason_message, event_id, raw_payload, payload_truncated, "
                  "kafka_partition, kafka_offset, received_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
INSERT_DLQ = """
;WITH ranked AS (
    SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.kafka_partition, s.kafka_offset ORDER BY s.received_ts) AS rn
    FROM #stage_dlq s
)
INSERT INTO ops.dlq_event (reason_code, reason_message, event_id, raw_payload, payload_truncated,
                           kafka_partition, kafka_offset, received_ts)
SELECT r.reason_code, r.reason_message, r.event_id, r.raw_payload, r.payload_truncated,
       r.kafka_partition, r.kafka_offset, CAST(r.received_ts AS DATETIME2(3))
FROM ranked r
WHERE r.rn = 1
  AND NOT EXISTS (SELECT 1 FROM ops.dlq_event d
                  WHERE d.kafka_partition = r.kafka_partition AND d.kafka_offset = r.kafka_offset)
"""
COUNT_DLQ_STAGED = "SELECT COUNT(*) FROM #stage_dlq"

FACT_STATEMENTS = (STAGE_FACTS, NEW_FACTS)
AGGREGATE_STATEMENTS = (AGG_SITE_STAGE, AGG_SITE_UPDATE, AGG_SITE_INSERT,
                        AGG_DEVICE_STAGE, AGG_DEVICE_UPDATE, AGG_DEVICE_INSERT)


class ServingWriter:
    """Writes one micro-batch at a time. connect() must return a DB-API connection (pyodbc)."""

    def __init__(self, connect, *, retries=3, delay=1.0, sleep=time.sleep):
        self._connect = connect
        self._retries = retries
        self._delay = delay
        self._sleep = sleep

    def _run(self, work):
        """Run work(conn) in one transaction, with a fresh connection per attempt."""
        for attempt in range(1, self._retries + 1):
            conn = self._connect()
            try:
                result = work(conn)
                conn.commit()
                return result
            except Exception as exc:  # noqa: BLE001
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001
                    pass
                if attempt < self._retries and is_transient(exc):
                    log.warning("SQL Server problem (attempt %d of %d), trying again: %s", attempt, self._retries, exc)
                    self._sleep(self._delay * attempt)
                    continue
                raise
            finally:
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass

    def write_facts(self, rows):
        """rows: tuples in FACT_COLUMNS order (times as 'yyyy-MM-dd HH:mm:ss.SSS' UTC text). Returns counts."""
        rows = [tuple(r) for r in rows]
        if not rows:
            return {"staged": 0, "inserted": 0}

        def work(conn):
            cursor = conn.cursor()
            cursor.fast_executemany = True
            for statement in FACT_STATEMENTS:
                cursor.execute(statement)
            cursor.executemany(LOAD_STAGE_FACTS, rows)
            missing = cursor.execute(MISSING_DEVICES).fetchall()
            if missing:
                raise ConfigError(
                    "E-CFG-003",
                    f"The SQL dimension tables do not contain device(s): {', '.join(str(m[0]) for m in missing)}.",
                    "Run: python scripts/init_db.py (it loads the reference data into SQL Server).")
            cursor.execute(INSERT_FACTS)
            inserted = cursor.execute(COUNT_NEW).fetchone()[0]
            if inserted:
                for statement in AGGREGATE_STATEMENTS:
                    cursor.execute(statement)
            return {"staged": len(rows), "inserted": inserted}

        result = self._run(work)
        log.info("Facts: %d staged, %d new, %d already present", result["staged"], result["inserted"],
                 result["staged"] - result["inserted"])
        return result

    def write_dlq(self, rows):
        """rows: tuples in DLQ_COLUMNS order. Returns counts."""
        rows = [tuple(r) for r in rows]
        if not rows:
            return {"staged": 0}

        def work(conn):
            cursor = conn.cursor()
            cursor.execute(STAGE_DLQ)
            cursor.executemany(LOAD_STAGE_DLQ, rows)     # no fast_executemany: payloads can be long text
            cursor.execute(INSERT_DLQ)
            return {"staged": len(rows)}

        return self._run(work)
