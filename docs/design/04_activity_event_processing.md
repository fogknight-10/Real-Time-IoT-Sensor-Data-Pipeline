# Activity diagram: checks applied to each event

The first failing check decides the reason code. The Python validator and the Spark job apply the same order (proved by `tests/unit/test_validator_parity.py`).

```mermaid
flowchart TD
    A([Message arrives]) --> B{"Valid JSON?"}
    B -- no --> R1["INVALID_JSON"]
    B -- yes --> C{"JSON object?"}
    C -- no --> R2["WRONG_TYPE"]
    C -- yes --> D{"All 7 fields present?"}
    D -- no --> R3["MISSING_FIELD"]
    D -- yes --> E{"Any field null?"}
    E -- yes --> R4["NULL_VALUE"]
    E -- no --> F{"Types right? value is a number"}
    F -- no --> R5["WRONG_TYPE"]
    F -- yes --> G{"event_id is a UUID?"}
    G -- no --> R6["BAD_EVENT_ID"]
    G -- yes --> H{"IDs and unit not empty or too long?"}
    H -- no --> R7["SCHEMA_VALIDATION_ERROR"]
    H -- yes --> I{"event_ts ISO 8601 UTC with Z?"}
    I -- no --> R8["BAD_TIMESTAMP"]
    I -- yes --> J{"More than 5 s in the future?"}
    J -- yes --> R9["FUTURE_TIMESTAMP"]
    J -- no --> K{"sensor_type in dictionary?"}
    K -- no --> R10["UNKNOWN_SENSOR_TYPE"]
    K -- yes --> L{"device registered and active?"}
    L -- no --> R11["UNKNOWN_DEVICE"]
    L -- yes --> M{"site matches the device?"}
    M -- no --> R12["SITE_MISMATCH"]
    M -- yes --> N{"sensor type matches the device?"}
    N -- no --> R13["SENSOR_TYPE_MISMATCH"]
    N -- yes --> O{"unit matches the sensor type?"}
    O -- no --> R14["UNIT_MISMATCH"]
    O -- yes --> P{"value inside the range?"}
    P -- no --> R15["OUT_OF_RANGE"]
    P -- yes --> Q{"ingest_ts minus event_ts over the watermark?"}
    Q -- yes --> LATE["late layer"]
    Q -- no --> S{"event_id seen within the watermark?"}
    S -- yes --> DUP["dropped as duplicate"]
    S -- no --> CLEAN["clean layer, then serving tables"]
    R1 --> DLQ["DLQ topic, then dlq layer"]
    R2 --> DLQ
    R3 --> DLQ
    R4 --> DLQ
    R5 --> DLQ
    R6 --> DLQ
    R7 --> DLQ
    R8 --> DLQ
    R9 --> DLQ
    R10 --> DLQ
    R11 --> DLQ
    R12 --> DLQ
    R13 --> DLQ
    R14 --> DLQ
    R15 --> DLQ
```
