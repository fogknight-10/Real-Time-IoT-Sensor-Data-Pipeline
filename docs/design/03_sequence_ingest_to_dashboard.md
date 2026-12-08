# Sequence diagram: one event from device to dashboard

The KPI is "Kafka ingest time to served time": 95th percentile at most 10 seconds, median at most 5 seconds. The SQL steps were tested with a recording stand-in for SQL Server and confirmed on the real stack (`scripts/smoke_sql.py`, the full run).

```mermaid
sequenceDiagram
    autonumber
    participant S as Simulator
    participant K as Kafka raw topic
    participant J as Spark job
    participant L as Lake (Parquet)
    participant Q as Kafka DLQ topic
    participant DB as SQL Server
    participant G as Grafana

    S->>K: publish event (key = device_id, idempotent producer)
    Note over K: broker stamps the message (append time) = ingest_ts
    K->>J: micro-batch (every 2 s on the latency path)
    J->>L: raw: payload unchanged, every 10 s
    J->>J: ordered checks, lateness test, de-duplication
    alt event is valid and on time
        J->>L: clean (partition event_date)
        J->>DB: stage rows, insert new facts, update 1-minute aggregates (one transaction)
        Note over DB: served_ts is set here
    else event is valid but late
        J->>L: late (partition event_date)
    else event is rejected
        J->>Q: reason_code, reason_message, payload, offset
        Q->>L: dlq (persister query)
        Q->>DB: insert if partition + offset is new
    end
    G->>DB: query aggregates and freshness (every 5 s)
    DB-->>G: rows
    Note over G: latency = served_ts minus ingest_ts, freshness = now minus max(served_ts) per site
```
