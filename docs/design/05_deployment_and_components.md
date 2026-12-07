# Deployment and component diagrams

## Deployment

One Docker Compose stack on a developer machine (Docker Desktop). Nothing is installed on the host except Docker.

```mermaid
flowchart LR
    subgraph HOST["Developer machine (Docker Desktop)"]
        BROWSER(["Browser / SSMS / VS Code"])
        REPO[("Repository folder<br/>data/lake, data/reference,<br/>logs, src")]
        subgraph STACK["Compose stack (default name: capstone)"]
            DEV["dev<br/>Python 3.12, Java 17, PySpark local,<br/>simulator, tests"]
            PIPE["pipeline (profile)<br/>streaming job<br/>restart: on-failure:5"]
            KAFKA["kafka 4.1<br/>KRaft, 1 broker, 9092"]
            SQL["sqlserver 2025<br/>1433"]
            AIR["airflow 3<br/>8080"]
            GRAF["grafana<br/>3000"]
            INIT["init (runs once)<br/>creates DB, topics"]
        end
    end
    DEV -- "bind mount /workspaces/capstone" --- REPO
    PIPE -- "bind mount /workspaces/capstone" --- REPO
    AIR -- "bind mount /workspaces/capstone" --- REPO
    DEV -- "9092" --> KAFKA
    PIPE -- "9092" --> KAFKA
    PIPE -- "ODBC (pyodbc)" --> SQL
    GRAF -- "SQL read-only login" --> SQL
    AIR -- "reads lake, writes ops tables" --> SQL
    INIT --> KAFKA
    INIT --> SQL
    BROWSER -- "8080" --> AIR
    BROWSER -- "3000" --> GRAF
    BROWSER -- "1433" --> SQL
```

The three containers that read the lake mount the repository at the **same path**, `/workspaces/capstone`, because Spark's file sink records absolute file paths.

## Components

```mermaid
flowchart LR
    REF[["data/reference<br/>sites, devices, sensor_types (CSV)"]]
    GEN["scripts/generate_reference_data.py"]
    SCHEMA["src/contracts<br/>sensor_event.schema.json (generated)"]
    subgraph COMMON["src/common"]
        REFMOD["reference.py"]
        ERR["errors.py<br/>catalogue, run_cli"]
        KCHK["kafka_check.py"]
    end
    subgraph DQ["src/data_quality"]
        VAL["event_validation.py<br/>ordered checks"]
        DREG["device_registry.py"]
        FUT["future_timestamp.py"]
    end
    SIM["src/simulator<br/>faults, run manifest"]
    subgraph STR["src/streaming"]
        PIPELINE["pipeline.py<br/>queries"]
        DEDUP["deduplication.py"]
        ADAPT["event_processing.py<br/>payload adapter"]
    end
    SCR["scripts<br/>create_topics, init_db,<br/>reconcile_run, smoke_test"]
    AIRDAG["src/airflow/dags<br/>reference load, DQ, backfill"]
    SERV["src/serving<br/>db, writer, DDL"]
    BATCH["src/batch + lake_checks<br/>backfill, counters, GE checks"]

    GEN --> REF
    GEN --> SCHEMA
    REF --> REFMOD
    REFMOD --> SIM
    REFMOD --> VAL
    REFMOD --> PIPELINE
    VAL --> DREG
    VAL --> FUT
    ADAPT --> VAL
    PIPELINE --> DEDUP
    SIM --> KCHK
    PIPELINE --> KCHK
    SIM --> ERR
    PIPELINE --> ERR
    SCR --> ERR
    SCR --> KCHK
    REF --> AIRDAG
    AIRDAG --> BATCH
    BATCH --> SERV
    PIPELINE --> SERV
    SCR --> SERV
```

Tests keep the interfaces honest: `test_consistency.py` (schema, settings, paths, topic names), `test_validator_parity.py` (Python and Spark agree), `test_pipeline_end_to_end.py` (the whole chain from files).
