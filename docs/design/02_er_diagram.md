# Entity relationship diagram

Physical model in SQL Server (database `iot_capstone`). Tables DIM_*, FACT_* and AGG_* are in schema `dw`; DLQ_EVENT, PIPELINE_RUN, PIPELINE_METRIC and DQ_RESULT are in schema `ops` (for example `dw.fact_sensor_reading`, `ops.dlq_event`). Column types are in baseline section 12; the diagram shows keys and the columns that carry meaning. The DDL is in `src/serving/sql/` and is applied by `scripts/init_db.py`; the aggregate tables hold `sum_value` and `reading_count`, and `avg_value` is a computed column. The Parquet layers are shown at the end.

```mermaid
erDiagram
    DIM_SITE ||--o{ DIM_DEVICE : "hosts"
    DIM_SENSOR_TYPE ||--o{ DIM_DEVICE : "is the type of"
    DIM_DEVICE ||--o{ FACT_SENSOR_READING : "sends"
    DIM_SITE ||--o{ FACT_SENSOR_READING : "located at"
    DIM_SENSOR_TYPE ||--o{ FACT_SENSOR_READING : "measures"
    DIM_SITE ||--o{ AGG_SENSOR_1MIN_SITE : "summarised for"
    DIM_SENSOR_TYPE ||--o{ AGG_SENSOR_1MIN_SITE : "summarised for"
    DIM_DEVICE ||--o{ AGG_SENSOR_1MIN_DEVICE : "summarised for"

    DIM_SITE {
        int site_key PK
        varchar site_id UK "S01 to S05"
        nvarchar site_name
        nvarchar region
    }
    DIM_SENSOR_TYPE {
        int sensor_type_key PK
        varchar sensor_type UK "temperature, humidity, co2, power"
        char code UK "T, H, C, P: the letter in device names"
        varchar unit "degree C, percent, ppm, W"
        decimal min_value
        decimal max_value
    }
    DIM_DEVICE {
        int device_key PK
        varchar device_id UK "S01T01 to S05P25: site, type letter, number"
        int site_key FK
        int sensor_type_key FK "one device, one sensor type"
        varchar status "active or retired"
        datetime2 registered_at
    }
    FACT_SENSOR_READING {
        uniqueidentifier event_id PK "producer UUID, MERGE key"
        int device_key FK
        int site_key FK
        int sensor_type_key FK
        datetime2 event_ts "UTC"
        datetime2 ingest_ts "Kafka append time, UTC"
        datetime2 served_ts "NEW: when the row became queryable"
        decimal value
        bit is_late
    }
    AGG_SENSOR_1MIN_SITE {
        datetime2 window_start PK
        int site_key PK
        int sensor_type_key PK
        datetime2 window_end
        decimal avg_value
        decimal min_value
        decimal max_value
        int reading_count
        datetime2 last_corrected_at "set by gold_backfill"
    }
    AGG_SENSOR_1MIN_DEVICE {
        datetime2 window_start PK
        int device_key PK
        datetime2 window_end
        decimal avg_value
        decimal min_value
        decimal max_value
        int reading_count
        datetime2 last_corrected_at
    }
    DLQ_EVENT {
        bigint dlq_id PK
        varchar reason_code
        nvarchar reason_message "NEW"
        uniqueidentifier event_id "null if unreadable"
        nvarchar raw_payload
        int kafka_partition UK
        bigint kafka_offset UK "with partition: MERGE key"
        datetime2 received_ts
    }
    PIPELINE_RUN {
        bigint run_id PK
        varchar job_name
        varchar status
        datetime2 started_at
        datetime2 ended_at
        bigint rows_in
        bigint rows_out
        bigint rows_rejected
    }
    PIPELINE_METRIC {
        bigint metric_id PK
        datetime2 metric_ts
        varchar metric_name "extra_fields_dropped, duplicates_dropped, late_events"
        bigint metric_value
        varchar dimension
    }
    DQ_RESULT {
        bigint dq_result_id PK
        varchar suite_name
        varchar target
        bit success
        int failed_expectations
        datetime2 evaluated_at
    }
```

## Logical notes and normalization decisions

- **Star schema.** One fact table at the grain "one valid reading"; three conformed dimensions. The aggregate tables are summary tables derived from the fact, kept so Grafana reads small tables.
- **One device, one sensor type.** `dim_device` holds `sensor_type_key`, so a sensor type is a property of the device, not of the event. The validator rejects an event whose `sensor_type` differs from the device's (`SENSOR_TYPE_MISMATCH`).
- **Site on the fact.** `site_key` repeats `dim_device.site_key` on purpose (star-schema denormalization) so per-site queries need no join to the device. It is safe because the validator rejects `SITE_MISMATCH`.
- **Natural keys.** `site_id`, `device_id`, `event_id` are business keys and never renamed; surrogate integer keys are used for joins. Dimension rows come from the three CSV files in `data/reference` (one source of truth).
- **Idempotent loads.** Each micro-batch is staged, inserted only where the `event_id` is new (`ops.dlq_event`: where `(kafka_partition, kafka_offset)` is new), and the aggregates are updated only from the rows actually inserted. A repeated micro-batch changes nothing.
- **Two aggregate grains** (Requirements: per-minute and per-site; Architecture: per device and per site). Averaging temperature with CO2 would be meaningless, so the site grain always includes `sensor_type_key`.
- `ops.pipeline_metric` is filled by a batch job that compares the raw, clean, late and DLQ layers; the streaming job does not count.

## Parquet layers (implemented)

| Layer | Columns | Partition |
|---|---|---|
| `raw/sensor_events` | raw_payload, kafka_topic, kafka_partition, kafka_offset, ingest_ts, ingest_date | ingest_date |
| `clean/sensor_events`, `late/sensor_events` | event_id, device_id, site_id, sensor_type, value, unit, event_ts, ingest_ts, event_date | event_date |
| `dlq/sensor_events` | reason_code, reason_message, event_id, raw_payload, payload_truncated, kafka_partition, kafka_offset, received_ts, received_date | received_date |
