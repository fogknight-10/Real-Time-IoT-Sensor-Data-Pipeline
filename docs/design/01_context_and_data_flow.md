# Context diagram and data flow

## Level 0: context

```mermaid
flowchart LR
    DEV(["IoT devices<br/>(simulated by the simulator)"])
    OPS(["Operator / analyst"])
    ENG(["Data engineer"])
    SYS["Real-Time IoT Sensor<br/>Data Pipeline"]
    DEV -- "sensor events (JSON)" --> SYS
    SYS -- "dashboards: freshness, throughput,<br/>latency, DLQ, aggregates" --> OPS
    ENG -- "reference data, settings,<br/>code changes" --> SYS
    SYS -- "run manifests, data quality results,<br/>error reference numbers" --> ENG
```

## Level 1: data flow

Stores are written with two vertical bars. All processes shown are implemented in the container; the parts that need SQL Server, Airflow or Grafana were first tested with stand-ins and then run on the real stack (`scripts/smoke_sql.py`, the full run).

```mermaid
flowchart TD
    DEV(["IoT devices / simulator"])
    REF[["data/reference<br/>sites, devices, sensor types"]]
    P1["P1 Publish to Kafka"]
    K1[("Kafka raw topic<br/>iot.sensor.raw")]
    P2["P2 Archive raw"]
    P3["P3 Validate and classify<br/>(ordered checks)"]
    P4["P4 Deduplicate within watermark"]
    P5["P5 Persist DLQ"]
    D1[["lake/raw"]]
    D2[["lake/clean"]]
    D3[["lake/late"]]
    K2[("Kafka DLQ topic<br/>iot.sensor.dlq")]
    D4[["lake/dlq"]]
    P7["P6 Serve to SQL Server<br/>insert new facts, update<br/>1-minute aggregates (built)"]
    DB[("SQL Server<br/>dw.* and ops.*")]
    P8["P7 Reference load<br/>Airflow DAG (built)"]
    P9["P8 Data quality<br/>Great Expectations (built)"]
    P10["P9 gold_backfill<br/>replay lake to SQL (built)"]
    GR(["Grafana"])

    DEV --> P1 --> K1
    K1 --> P2 --> D1
    K1 --> P3
    REF -. "units, ranges, devices" .-> P3
    P3 -- "valid, on time" --> P4 --> D2
    P3 -- "valid, late" --> D3
    P3 -- "rejected + reason" --> K2 --> P5 --> D4
    P4 --> P7
    D3 --> P7
    K2 --> P7
    P7 --> DB
    REF --> P8 --> DB
    D2 --> P9 --> DB
    D2 --> P10
    D3 --> P10
    P10 --> DB
    DB --> GR
```

Notes
- P3 reads the same reference files as the simulator, the Python validator and the contract schema; a unit or a range cannot differ between them.
- Late means Kafka ingest time minus event time is longer than the watermark (2 minutes). Late events are kept, never dropped.
- Rejected events keep the original payload, a reason code and a plain message.
