# Real-Time IoT Sensor Data Pipeline

**Digital Egypt Pioneers Initiative (DEPI) | Track: Microsoft Data Engineer | ONL5_AIS5_G1 | Team_1 | 2026**

An end-to-end, real-time data pipeline for IoT sensor data. A Python device simulator publishes readings (temperature, humidity, CO2, power draw) from a fleet of devices across several sites. The readings flow through Kafka, are validated, deduplicated and aggregated by a PySpark Structured Streaming job, are stored in layered storage, and are served to a live Grafana dashboard. Bad records are quarantined in a dead-letter store instead of being lost or crashing the pipeline.

The whole stack runs locally from Docker Compose, uses free tools only, and is tested with late, duplicate and malformed events.

---

## Table of contents

1. [Architecture](#architecture)
2. [Technology stack](#technology-stack)
3. [Repository structure](#repository-structure)
4. [Prerequisites](#prerequisites)
5. [Installation and configuration](#installation-and-configuration)
6. [Running the pipeline](#running-the-pipeline)
7. [Service endpoints](#service-endpoints)
8. [Event contract](#event-contract)
9. [Airflow DAGs](#airflow-dags)
10. [Data quality](#data-quality)
11. [KPIs](#kpis)
12. [Testing](#testing)
13. [Troubleshooting](#troubleshooting)
14. [Documentation](#documentation)
15. [Team and workflow](#team-and-workflow)
16. [Project status](#project-status)

---

## Architecture

Event-driven, Kappa-style design with layered storage. Kafka is the replayable log, and a single streaming job produces the clean and aggregated layers.

```
 Python simulator ──► Kafka (raw topic) ──► PySpark Structured Streaming
 (fault injection)         │                    │   parse, validate, deduplicate,
                           │                    │   event-time windows + watermark
                           │                    │
                           ▼                    ├──► Kafka (dead-letter topic) ──► durable dead-letter storage
                    Kafka dead-letter           ├──► Parquet lake: raw / clean / aggregated / late-events
                                                └──► SQL Server Developer (serving tables) ──► Grafana dashboard

 Apache Airflow ── orchestrates: health checks, data-quality report, compaction, backfill, maintenance
 Great Expectations ── validates stored clean Parquet and SQL Server tables
```

Key behaviours:

- **Validation:** required fields, types, value ranges per sensor type. Invalid events go to the dead-letter topic with the failure reason and original payload.
- **Deduplication:** by `event_id` within the watermark.
- **Layers:** the lake under `LAKE_ROOT` (`data/lake`, git-ignored) has `raw`, `clean`, `late` and `dlq`, each in a `sensor_events` folder, plus `_checkpoints`; `gold` is added with the aggregation job. `raw` is partitioned by `ingest_date`, `clean` and `late` by `event_date`, `dlq` by `received_date`.
- **Late data:** an event is late when its Kafka ingest time is more than the watermark (starting value 2 minutes) after its event time. Late events go to `late/` and are corrected by the `gold_backfill` DAG. Because the rule uses the Kafka timestamp, replaying a topic classifies events the same way as the first run.
- **Reliability:** failed writes are retried, writes are idempotent, and an event counts as persisted only after the required writes are verified.
- **Replay:** the Kafka raw topic keeps 7 days; the raw Parquet layer is kept for the whole project, so replay after 7 days uses Parquet.

## First run on the real stack

Run these once, in this order, and keep the output for the test report. After a change to the Dockerfile (or when upgrading, see `docs/RELEASE_NOTES.md`) rebuild first.

```bash
docker compose build dev pipeline monitor init         # fails here if a Spark Kafka jar is missing from the image
docker compose up -d                                   # Kafka, SQL Server, Airflow, Grafana (init creates topics, tables, reference data)
docker compose exec dev python scripts/smoke_sql.py    # the SQL layer: retried batches, aggregates, dead letters (cleans up after itself)
docker compose --profile pipeline up -d pipeline monitor   # the streaming job and the lag/uptime monitor
docker compose --profile pipeline ps                   # pipeline must be Up (not restarting, not Exited)
docker compose logs pipeline --tail 50                 # must show "Starting: 500 devices ..." and "All 7 queries started"
docker compose exec dev python -m src.simulator.simulator --rate 50 --duration 120   # then 500
docker compose logs pipeline --tail 50                 # must now show "First batch committed: ..." and no errors
docker compose exec dev python scripts/reconcile_run.py   # simulator manifest against the lake
docker compose exec dev python scripts/monitor.py --once  # lag figure and kafka / sql_server / streaming_job
docker compose exec dev python scripts/run_dq.py          # data quality on the lake and SQL Server
```

**Do not trust a run until `ps` shows the pipeline Up and the log shows the first-batch line.** A lake whose layers hold only `_spark_metadata` means the job was not running. The monitor reports `streaming_job` as down when the job's heartbeat (`data/lake/_checkpoints/_heartbeat.json`, written every 5 s) is older than 25 s, when it stopped, or when messages wait and no batch has been committed.

The expected counts for a run come from its manifest (`data/sim_runs/*.json`, section `expected_after_pipeline`: `valid_unique_events`, `dlq_total`, `late_events`); `reconcile_run.py` compares them with the lake. `python scripts/reconcile_run.py --help` prints its usage.

Open Grafana at http://localhost:3000 (dashboard "IoT Sensor Pipeline" in the folder "IoT Pipeline"). If a step prints `ERROR [code]`, look the code up in "Errors and what to do" below.

## SQL Server and the dashboard

`scripts/init_db.py` creates database `iot_capstone`, the tables in `src/serving/sql/` and the dimension rows from `data/reference`. The streaming job writes each micro-batch in one transaction: new facts into `dw.fact_sensor_reading` (`served_ts` is set by SQL Server), then the 1-minute aggregates `dw.agg_sensor_1min_site` and `dw.agg_sensor_1min_device` from the rows actually inserted, and dead letters into `ops.dlq_event`. A retried batch changes nothing. Set `SERVING_ENABLED=false` to run the lake only.

The Grafana dashboard is generated by `python grafana/build_dashboard.py` and loaded from `grafana/dashboards/`. Consumer lag and uptime come from the `monitor` service (`scripts/monitor.py`, profile `pipeline`): every `MONITOR_INTERVAL_SECONDS` (default 10) it checks Kafka, SQL Server and the streaming job, and writes the results to `ops.health_check` and `ops.pipeline_metric` (`consumer_lag_messages`, `consumer_lag_ms`). `python scripts/monitor.py --once` runs a single check and prints it. If the monitor is stopped, the lag panel shows no data and uptime drops (decisions D43, D44).

## Batch jobs

| Command | What it does | Airflow DAG |
|---|---|---|
| `python scripts/load_reference.py` | Creates missing tables, loads the reference data | `iot_reference_load` (manual) |
| `python scripts/run_dq.py [--day]` | Great Expectations on the clean and late layers, plus checks on the SQL tables, into `ops.dq_result` | `iot_dq_validation` (hourly) |
| `python scripts/gold_backfill.py [--from --to]` | Replays the lake into SQL Server (only missing events are inserted), then compares counts and sums | `iot_gold_backfill` (daily) |
| `python scripts/compute_metrics.py [--day]` | Daily counters into `ops.pipeline_metric` | `iot_gold_backfill` (after the backfill) |

The DAGs run the scripts from `/workspaces/capstone`, the path the lake was written from, through `scripts/run_batch_job.py`, which records every run (D50). `iot_batch_cycle` runs all of them in order.

## Reference data

The fleet and the sensor rules are defined once, in `data/reference/`:

| File | Content |
|---|---|
| `sensor_types.csv` | sensor type, one-letter code (`T` temperature, `H` humidity, `C` CO2, `P` power), unit, minimum and maximum (temperature °C -40 to 85, humidity % 0 to 100, co2 ppm 0 to 5,000, power W 0 to 5,000) |
| `sites.csv` | `S01` to `S05` |
| `devices.csv` | 500 devices, 100 per site, 25 of each sensor type per site. A device name says where it is and what it measures: `S01T01` is site S01, Temperature sensor 01. Numbers run 01 to 25 within each site and type (`S01T01` to `S05P25`) |

The simulator, the Python validator, the Spark job, the contract schema and (later) the SQL Server seed load all read these files. The schema `src/contracts/sensor_event.schema.json` is generated from them (`python scripts/generate_reference_data.py`); a test fails if the two drift apart. Site names and regions are placeholders until the team defines real ones.

## Design documents

`docs/design/` holds the design diagrams (context and data flow, ER, sequence, activity, deployment and components, dashboard wireframes) as Mermaid, which GitHub draws. `docs/decisions/` holds the decision log and the interface specification. `docs/RELEASE_NOTES.md` lists what changed and how to move an existing `.env`.

## Technology stack

| Layer | Tool | Role |
|---|---|---|
| Data source | Python simulator | Generates sensor events with fault injection |
| Messaging | Apache Kafka | Partitioned event log (by device ID) plus a dead-letter topic |
| Stream processing | PySpark Structured Streaming | Per-event validation, deduplication, watermarks, windows |
| Lake storage | Apache Parquet | Raw and clean layers for history and replay |
| Serving layer | SQL Server Developer | Relational tables (keys and constraints) for the dashboard and analysts |
| Data quality | Great Expectations | Expectation suites on stored clean Parquet and SQL Server tables, daily report |
| Orchestration | Apache Airflow | Six DAGs: batch jobs, the batch cycle and the full run |
| Dashboard | Grafana | Live panels on the SQL Server serving tables |
| Testing | pytest | Unit, integration and quality tests |
| DevOps | Docker Compose, GitHub | One-command run, version control |

All tools are free to use. SQL Server Developer edition is licensed for development and testing only.

## Repository structure

```
.
├── README.md                    This file
├── docker-compose.yml           Live stack: dev, kafka, sqlserver, airflow, init, grafana (pinned images)
├── docker-compose.test.yml      Overrides for the isolated check stack (used with .env.test)
├── .env.example                 Optional overrides for the dev defaults (no real credentials)
├── .env.test                    Settings for the check stack (committed, dev defaults only)
├── .dockerignore
├── .gitignore
├── setup_structure.py           Creates any missing folders (with .gitkeep) and lists missing environment files
├── requirements.txt             Python packages (dev container and Airflow jobs virtualenv)
├── requirements-dev.txt         Dev-only packages (pytest, JupyterLab, matplotlib)
├── .devcontainer/               Dev container: devcontainer.json and Dockerfile (Python 3.12, Java 17, ODBC 18)
├── airflow/
│   └── Dockerfile               Airflow 3.3.1 image with Java, ODBC and a separate jobs virtualenv
├── grafana/
│   └── provisioning/            Pre-configured SQL Server datasource (dashboards added later)
├── scripts/                     Environment scripts: init_db.py, create_topics.py, smoke_test.py,
│                                _common.py, check-clean-build.ps1
├── docs/
│   ├── dev-environment.md       Team setup guide for the Docker environment
│   ├── planning/                Planning document and literature review
│   ├── requirements/            Requirements document
│   ├── design/                  Diagrams, schema, wireframes
│   ├── testing/                 Test plan, test report, bug reports
│   └── final/                   Technical documentation, user manual, presentation, infographic, demo
├── src/
│   ├── contracts/               Event schema (sensor_event.schema.json) and reference data
│   ├── simulator/               Device simulator and fault injection
│   ├── streaming/               PySpark Structured Streaming jobs (pipeline.py, event_processing.py, deduplication.py)
│   ├── serving/                 SQL Server serving tables and load logic (sql/ holds the DDL)
│   ├── batch/                   Batch jobs run by Airflow: gold_backfill, lake_compaction, warehouse_maintenance
│   ├── dashboard/               Grafana dashboards
│   ├── data_quality/            Great Expectations checks on the lake and SQL tables
│   └── airflow/dags/            Airflow DAGs (healthcheck, batch jobs, batch cycle, full run)
└── tests/                       unit/, integration/, data_quality/, fixtures/
```

`scripts/` holds the environment scripts that run the Docker stack; pipeline code lives under `src/`. Airflow reads its DAGs from `src/airflow/dags/` (mounted into the container by `docker-compose.yml`).

> `src/simulator/`, `src/streaming/`, `src/contracts/` and `tests/` contain working code. The remaining folders under `src/` hold only a `.gitkeep` placeholder (plus an empty `__init__.py` for Python packages) until their code is added. Delete the `.gitkeep` when you add real files. Run `python setup_structure.py` to recreate any missing folder, and update this tree if the layout changes before submission.

## Prerequisites

- Docker Desktop (Windows or macOS) or Docker Engine with the Compose plugin (Linux)
- Git
- Memory: the full stack (Kafka, Spark, SQL Server, Airflow, Grafana) is memory-hungry. Give Docker enough RAM, and use the reduced demo profile and per-container limits on small laptops. *(Record the minimum tested RAM here once measured.)*
- Free ports on the host: see [Service endpoints](#service-endpoints)

No native installs of Kafka, Spark, SQL Server or Airflow are needed. Everything runs in containers.

## Installation and configuration

1. Clone the repository:

   ```bash
   git clone <repository-url>
   cd <repository-folder>
   ```

2. (Optional) Create your own environment file to override the dev defaults (passwords, ports, topic names). Every setting has a default in `docker-compose.yml`, so the stack also starts without it:

   ```bash
   cp .env.example .env
   ```

   Never commit `.env`. It is listed in `.gitignore`. The credentials in the defaults are for local development only.

3. Open the folder in VS Code and choose **Dev Containers: Reopen in Container**, or open it in GitHub Codespaces, to work in the same environment the stack runs in. Open the folder that directly contains `.devcontainer/`. See `docs/dev-environment.md` for the full setup guide.

### Installing a new build

A build is a zip with the code only. **Replace the code, keep the data.** The zip contains no `data\lake`, no `data\sim_runs` and no `docs\testing\runs`, so unpacking it over your folder cannot overwrite them. (It does contain `data\reference`, the committed reference CSV files, which are part of the code.)

Never touch: `data\lake` (the Parquet layers and, inside it, `data\lake\_checkpoints`), `data\sim_runs` (simulator manifests), `docs\testing\runs` (the run reports you keep for the capstone discussion) and your own `.env`.

Steps on Windows, in PowerShell, with the project in `G:\DEPI\Capstone_Container` and the zip in `G:\DEPI`:

1. Stop the stack. Never add `-v`: it deletes the SQL Server, Kafka and Grafana volumes.

   ```powershell
   cd G:\DEPI\Capstone_Container
   docker compose --profile pipeline down
   ```

2. Unpack the zip into a scratch folder (this makes `G:\DEPI\new_build\Capstone_Container`):

   ```powershell
   Expand-Archive -Path G:\DEPI\Capstone_Container_v8_6.zip -DestinationPath G:\DEPI\new_build
   ```

3. Delete the old code folders, so no file removed from the new build lingers. These six hold only code:

   ```powershell
   Remove-Item -Recurse -Force src, scripts, tests, airflow, grafana, .devcontainer
   ```

4. Copy the new build over the project. `robocopy /E` adds and overwrites files and deletes nothing, so `data\lake`, `data\sim_runs`, `docs\testing\runs` and `.env` stay as they are:

   ```powershell
   robocopy G:\DEPI\new_build\Capstone_Container G:\DEPI\Capstone_Container /E
   ```

   (Robocopy exit codes 0 to 7 mean success.) Then delete `G:\DEPI\new_build`.

5. Rebuild and start:

   ```powershell
   cd G:\DEPI\Capstone_Container
   docker compose build
   docker compose up -d
   docker compose --profile pipeline up -d pipeline monitor
   ```

**Do not delete `data\lake\_checkpoints`** (the folder is under `data\lake`, not `data\checkpoints`). It holds the position of every streaming query. Without it the job starts again from the first message of the topic: the job logs `no checkpoint found: reading iot.sensor.raw from the beginning (N messages)`, the first batch can run for minutes, and the batch numbers start again at 0 (the SQL writer skips rows that already exist, so nothing is counted twice). Remove it only on purpose, for example after changing the shuffle-partition setting (D51).

## Running the pipeline

Start the whole stack with one command:

```bash
docker compose up -d
```

Check that the services are healthy:

```bash
docker compose ps
```

Stop the stack cleanly:

```bash
docker compose down
```

To also remove stored volumes (this deletes all data):

```bash
docker compose down -v
```

`docker compose up -d` starts Kafka, SQL Server, Airflow, Grafana and the dev container. A one-shot `init` container creates the `data/` folder, the `iot_capstone` database, the read-only Grafana login and the Kafka topics, then exits (status *Exited (0)*). Grafana starts after `init` finishes. Verify the setup from the dev container terminal:

```bash
python scripts/smoke_test.py
```

Four `OK` lines are expected. An isolated check stack (`scripts/check-clean-build.ps1`, PowerShell) builds a throw-away copy on other ports with a `_test` database and deletes it afterwards, so the live data is never touched.

> A reduced demo profile does not exist yet. Add it to `docker-compose.yml` and document it here if small laptops need it.

### Simulator settings

The simulator reads the devices from `data/reference/devices.csv`. Each device sends readings of its own sensor type (one device, one sensor type), in turn, so every device sends the same number of events. By default it damages a share of the events on purpose: 2% late, 1% duplicate, 1% malformed and 1% out of range. When a run ends it writes a manifest to `data/sim_runs/` listing exactly what was injected and confirmed by Kafka, so the dead-letter queue can be checked against it.

**Safe isolated-topic demo** (does not publish to the raw pipeline topic):

```powershell
docker compose exec dev python /workspaces/capstone/src/simulator/simulator.py --topic iot.sensor.integration-test --rate 2 --duration 30
```

**Feed the pipeline** (publishes events to `iot.sensor.raw`):

```powershell
docker compose exec dev python /workspaces/capstone/src/simulator/simulator.py --topic iot.sensor.raw --rate 1 --duration 60
```

The default topic is `iot.sensor.raw`. Specify `--topic` explicitly to avoid accidentally feeding the pipeline.

| Option | Default | Description |
|---|---|---|
| `--bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` or `kafka:9092` | Kafka bootstrap servers |
| `--topic` | `RAW_TOPIC` or `iot.sensor.raw` | Destination topic |
| `--reference-dir` | `REFERENCE_DIR` or `data/reference` | Folder with `sensor_types.csv`, `sites.csv`, `devices.csv` |
| `--rate` | `1` | Events per second |
| `--duration` | `60` | Duration in seconds; `0` runs until interrupted |
| `--seed` | Not set | Optional random seed |
| `--late-pct`, `--duplicate-pct`, `--malformed-pct`, `--out-of-range-pct` | `2`, `1`, `1`, `1` (or `SIM_PCT_*`) | Share of events damaged on purpose, in percent |
| `--extra-field-pct` | `0` (or `SIM_PCT_EXTRA_FIELD`) | Share of valid, on-time events that carry one extra field (`firmware`); the pipeline drops it and counts it (D45) |
| `--late-delay-seconds` | `180` | How old a late event is (the watermark is 120 s) |
| `--run-dir` | `data/sim_runs` | Where the run manifest is written |
| `--kafka-timeout` | `30` | Seconds to keep retrying when Kafka is unreachable |
| `--log-level` | Not set | Logging level |

Supported types are temperature (-40 to 85 °C), humidity (0 to 100%), CO2 (0 to 5,000 ppm), and power (0 to 5,000 W). The simulator is run manually through the dev container, not as a separate Compose service.

## Service endpoints

| Service | Address | Notes |
|---|---|---|
| Airflow | http://localhost:8080 | DAG UI. Standalone mode with no login (dev only) |
| Grafana | http://localhost:3000 | Dashboard. User `admin`, password from `GRAFANA_ADMIN_PASSWORD` (default `admin`) |
| SQL Server | `localhost,1433` | Connect with SSMS or Azure Data Studio as `sa`, tick *Trust server certificate* |
| Kafka | `kafka:9092` | Reachable from inside Docker only; use the dev container terminal |

Ports and passwords can be changed in `.env`. Never expose these services outside your machine. Airflow has no login.

## Event contract

Every event carries the fields below. The machine-readable schema is in `src/contracts/sensor_event.schema.json`, and test cases are in `tests/fixtures/contract_test_cases.jsonl`.

| Field | Type | Rule |
|---|---|---|
| `event_id` | string | Required; UUID created by the producer, reused when a send is retried |
| `device_id` | string | Required; must exist in `data/reference/devices.csv` |
| `site_id` | string | Required; must match the site registered for the device, otherwise dead-letter |
| `sensor_type` | string | One of `temperature`, `humidity`, `co2`, `power`; unknown types go to the dead-letter queue |
| `value` | double | Required, not null; temperature -40 to 85 °C, humidity 0 to 100 %, CO2 0 to 5,000 ppm, power 0 to 5,000 W |
| `unit` | string | Matches the sensor type (°C, %, ppm, W) |
| `event_ts` | timestamp | Required; ISO 8601 in UTC with `Z`; rejected if more than 5 s in the future |

Other rules: missing or null required fields go to the dead-letter queue; extra fields are dropped and counted. Each record also carries four UTC timestamps for measurement: event time, ingest time (Kafka append time), processed time and served time.

## Airflow DAGs

| DAG | Schedule | Purpose |
|---|---|---|
| `capstone_healthcheck` | manual | Runs `scripts/smoke_test.py` with the jobs virtualenv |
| `iot_reference_load` | manual | Creates missing tables, loads the reference data |
| `iot_dq_validation` | hourly | Great Expectations on the clean and late layers and the SQL tables |
| `iot_gold_backfill` | daily 00:30 UTC | `gold_backfill`, then the daily counters |
| `iot_batch_cycle` | daily 02:00 UTC, or on demand | The whole batch scope in order (reference load, backfill, counters, data quality) and a report of the run |
| `iot_full_run` | manual, with parameters | A full end-to-end run; `FULL_RUN_LAG_GRACE_SECONDS` / parameter `lag_grace_seconds` sets the start-up grace (default 15 s) for the lag KPI; the default run is 300 s at 500 events/s |

Every batch job runs through `scripts/run_batch_job.py`, which records each run (JSON file, day summary, `ops.batch_job_run`) and returns the job's exit code, so a failed job is still a failed task.
`iot_full_run` and `scripts/full_run.py` run the whole process (preflight, simulator, drain, reconciliations, batch jobs, KPIs) and write `report.md` to `docs/testing/runs/full/<run id>/`.
Airflow cannot control Docker: start the services first with `docker compose --profile pipeline up -d pipeline monitor`. The procedure, the files and what to keep for the discussion are in [docs/testing/RUN_PROCEDURE.md](docs/testing/RUN_PROCEDURE.md) (decision D50).

## Data quality

Quality is checked at two levels:

- **Inside the stream (Spark):** fast per-event structural checks (schema, types, ranges) and dead-letter routing.
- **After storage (Great Expectations):** expectation suites validate the stored clean Parquet and SQL Server tables, run on a schedule through `dq_daily_report` and on demand, with stored validation results and generated data docs.

A reconciliation check compares produced, stored, rejected and duplicate-suppressed event counts.

## KPIs

Targets are initial values, validated in the benchmark run and reported in the test report.

| KPI | Target |
|---|---|
| Processing latency (Kafka ingest time to served time) | p95 of 10 s or less; median of 5 s or less |
| Throughput | 500 events/s sustained; 1,000 events/s peak |
| Data freshness | 15 s or less |
| Error / dead-letter rate | 100% of injected invalid events captured with a reason; under 0.1% pipeline-caused failures |
| Pipeline availability | 99% or more over a 2-hour soak |
| Recovery time | 60 s or less per tested service |
| Data completeness (extra) | 100% |
| Duplicate rate (extra) | 0 |
| Consumer lag (extra) | 5 s or less under normal load |

The benchmark runs three scenarios: normal load, peak load, and a fault-injection run with late, duplicate and malformed events. Results and the machine specification go into `docs/testing/`.

## Running the streaming job

Start the stack, create the topics, then start the job and the simulator in two dev-container terminals:

```bash
# start the job: validate, deduplicate, write raw / clean / late / dlq Parquet and the DLQ topic
docker compose --profile pipeline up -d pipeline monitor   # restarts itself up to 5 times after an unexpected or dependency error, never after exit code 2

# publish simulated events (500 events/s = one reading per device per second)
docker compose exec dev bash -lc "cd /workspaces/capstone && python -m src.simulator.simulator --help"
```

The job reads these variables (defaults in `docker-compose.yml`, described in `.env.example`): `RAW_TOPIC`, `DLQ_TOPIC`, `KAFKA_STARTING_OFFSETS`, `REFERENCE_DIR`, `LAKE_ROOT`, `EVENT_WATERMARK` (late limit, deduplication window and aggregation watermark), `TRIGGER_FILE_SINK` (Parquet writes, 10 s), `TRIGGER_LATENCY_PATH` (DLQ topic, 2 s) and `SPARK_SHUFFLE_PARTITIONS` (default 4; Spark's own default of 200 made 2 s batches take 5 to 12 s on one machine, D51). A stateful query keeps this number in its checkpoint, so after changing it remove `data/lake/_checkpoints` once (and let the job re-read from the start; the SQL writer skips rows that already exist). The Spark console progress bar is switched off so it cannot break the log lines. The Kafka connector jars are copied into PySpark's `jars/` folder when the image is built (the build fails if one is missing), so no download happens at run time. At start-up the job loads the connector classes before it starts any query; a missing one stops it with `E-CFG-006` (exit code 2, not retried). `KAFKA_STARTING_OFFSETS` defaults to `earliest`: a start or restart before the first batch is committed reads the topic from the beginning, so no event is skipped (decision D48).

Rejected events carry one reason code. The first failing check decides it, in this order: `INVALID_JSON`, `WRONG_TYPE` (the message is not a JSON object), `MISSING_FIELD`, `NULL_VALUE`, `WRONG_TYPE` (a field has the wrong type), `BAD_EVENT_ID`, `SCHEMA_VALIDATION_ERROR` (empty or too long), `BAD_TIMESTAMP`, `FUTURE_TIMESTAMP`, `UNKNOWN_SENSOR_TYPE`, `UNKNOWN_DEVICE`, `SITE_MISMATCH`, `SENSOR_TYPE_MISMATCH`, `UNIT_MISMATCH`, `OUT_OF_RANGE`. `PROCESSING_ERROR` is used only when the job itself fails on one event. The Python validator and the Spark job give the same code for every payload (tested in `tests/unit/test_validator_parity.py`).

## Testing

Run the unit and integration suites in the dev container:

```bash
docker compose exec dev pytest -q /workspaces/capstone/tests/unit /workspaces/capstone/tests/integration
```

The Kafka integration test is opt-in and uses the dedicated `iot.sensor.integration-test` topic, not `iot.sensor.raw`:

```bash
docker compose exec -e RUN_KAFKA_INTEGRATION=1 dev pytest -q -s /workspaces/capstone/tests/integration/test_simulator_kafka.py
```

The opt-in test may create the test topic if absent and does not delete topics. Leave `RUN_KAFKA_INTEGRATION` unset for the default test run.

`tests/integration/test_pipeline_kafka.py` runs the pipeline queries against a real broker with the real Spark Kafka connector (temporary topics, deleted afterwards) and checks that valid events land in `clean/` and invalid ones in `dlq/`. It runs on the isolated test stack, where `RUN_KAFKA_INTEGRATION=1` is already set: `docker compose --env-file .env.test -p capstone-test up -d --build`, then `docker compose --env-file .env.test -p capstone-test exec dev pytest tests/integration -q`.

Last verified results: see the line at the end of `docs/RELEASE_NOTES.md` (measured in a sandbox with the pinned PySpark 4.2.0; re-run in the dev container before submission and update it). The opt-in Kafka integration test (`RUN_KAFKA_INTEGRATION=1`) was not run for this version.

## Errors and what to do

The project treats problems in three ways.

1. **Bad data** never stops a job. The event goes to the dead-letter queue (`dlq/` Parquet and the `iot.sensor.dlq` topic) with its original payload, a `reason_code` and a plain-language `reason_message`.
2. **Operator problems** (a wrong setting, a missing file, Kafka not running) stop the job at once with one message that says what to do. Exit code 2 means a setting or file is wrong; exit code 3 means something the job depends on is not available.
3. **Anything unexpected** prints a short message with a reference number and saves the full technical details to `logs/errors/` (change the folder with `ERROR_LOG_DIR`). Exit code 1. If it happens, run the job once more; if it repeats, send the log file to the team and keep it. Add `logs/` to `.gitignore`.

| Code | What it means | What to do |
|---|---|---|
| `E-CFG-001` | A setting has an invalid value, such as `EVENT_WATERMARK=2 minutez` | Fix the value in `.env` and start again |
| `E-CFG-002` | A required file or folder was not found or cannot be read (reference data, event contract) | Check `REFERENCE_DIR`; restore the file or run `python scripts/generate_reference_data.py` |
| `E-CFG-003` | A file has invalid content (wrong header, bad value, not saved as UTF-8); the message names the file and line | Fix the syntax; save as UTF-8 without BOM |
| `E-CFG-004` | The data folder cannot be created, written to, or the disk is full | Check `LAKE_ROOT`, permissions and free space |
| `E-CFG-005` | Reserved: a required setting is missing | Set it in `.env` |
| `E-CFG-006` | The Spark Kafka connector in this image is incomplete (a jar is missing). Exit code 2: the job is **not** restarted | Rebuild: `docker compose build dev pipeline monitor init`, then `docker compose up -d` and start `pipeline monitor` again |
| `E-DEP-001` | Kafka cannot be reached | Check `docker compose ps` and `KAFKA_BOOTSTRAP_SERVERS` (`kafka:9092` inside the dev container) |
| `E-DEP-002` | A Kafka topic does not exist | Run `python scripts/create_topics.py` |
| `E-DEP-003` | Spark cannot find its Kafka connector | Run inside the dev container, or rebuild the dev image |
| `E-DEP-004` | Kafka reported another error | Read `docker compose logs kafka`; the technical details file has the exact error |
| `E-DEP-005` | The simulator queued events that Kafka never confirmed | Check Kafka and the topic, then run it again |
| `E-DEP-006` | SQL Server is not reachable or rejected the login | Check `MSSQL_SA_PASSWORD` (SQL Server keeps the password from its first start) and `docker compose ps` |
| `E-RUN-002` | Saved progress (a checkpoint) no longer matches Kafka or the job, for example after a topic was recreated | Stop the job, delete the checkpoint folder named in the details file (under `data/lake/_checkpoints`), start again |
| `E-RUN-003` | Full run, drain step: the streaming job did not catch up with a topic within 120 s; the message names every query still behind and its remaining messages (reconciliation is not started) | Read the pipeline log (`docker compose logs pipeline`), wait until it has caught up, run again |
| `E-UNX-000` | Unexpected internal error | Use the reference number and the log file path printed with the message |

Reason codes written to the DLQ, each with a fixed plain message in `reason_message`: `INVALID_JSON`, `WRONG_TYPE`, `MISSING_FIELD`, `NULL_VALUE`, `BAD_EVENT_ID`, `UNKNOWN_SENSOR_TYPE`, `BAD_TIMESTAMP`, `FUTURE_TIMESTAMP`, `UNIT_MISMATCH`, `OUT_OF_RANGE`, `UNKNOWN_DEVICE`, `SITE_MISMATCH`, `SCHEMA_VALIDATION_ERROR` (a field has an invalid format or length) and `PROCESSING_ERROR` (an internal problem with one event; the cause is in the log).

## Troubleshooting

| Problem | What to try |
|---|---|
| A container exits or restarts repeatedly | Check `docker compose logs <service>`. Low memory is the most common cause, especially for SQL Server. |
| SQL Server will not start | Confirm the password in `.env` meets SQL Server's complexity rules and that Docker has enough RAM. |
| A port is already in use | Change the host port in `.env` or stop the program using it. |
| Dashboard shows no data | Check that the simulator and the streaming job are running, then check the freshness and quality panels. |
| Consumer lag keeps growing | Lower the simulator rate or use the reduced demo profile. Run `python scripts/monitor.py --once` to see which component is down. |
| The lag panel says "No data" | The monitor is not running: `docker compose --profile pipeline up -d monitor`. |
| The pipeline log shows `NoClassDefFoundError` ... `kafka010` | The image lacks a Kafka jar (code `E-CFG-006`). Rebuild: `docker compose build dev pipeline monitor init`. |
| The lake layers hold only `_spark_metadata`, `reconcile_run.py` reports found 0 | The streaming job was not running. Check `docker compose --profile pipeline ps` and `docker compose logs pipeline`. |
| `streaming_job` is down in the monitor | Read its detail: no heartbeat or stopped = job not running; "no batch committed yet" = messages wait and nothing was processed; "offsets did not move" = job stuck. |
| `docker compose exec dev python scripts/...` cannot find the script | Recreate the dev container: `docker compose up -d --force-recreate dev` (v8.2 sets its working folder). |

Shared troubleshooting notes live in `docs/final/`.

## Documentation

| Stage | Location | Due |
|---|---|---|
| Planning, literature review, requirements | `docs/planning/`, `docs/requirements/` | 19 Oct 2026 |
| System analysis and design | `docs/design/` | 6 Nov 2026 |
| Implementation | `src/`, `tests/`, this README | 30 Nov 2026 |
| Testing, final presentation and reports | `docs/testing/`, `docs/final/` | 4 Dec 2026 |

Internal feature freeze: 23 Nov 2026.

## Team and workflow

| Member | Role |
|---|---|
| Member 1 | Team lead, documentation, presentation |
| Member 2 | Kafka and simulator |
| Member 3 | PySpark and data quality |
| Member 4 | Storage, ER and dashboard |
| Member 5 | QA, DevOps and GitHub |

*(Replace "Member N" with names when the team is ready to publish them.)*

Working agreements:

- One feature branch per task, merged through a pull request reviewed by someone other than the author.
- Meaningful commit messages and pull request descriptions.
- Interfaces (event schema, topic names, table names) are fixed early. Changes go through an issue and a pull request.
- No credentials, data dumps or large files are committed.

## Project status

| Milestone | Status |
|---|---|
| Planning, literature review, requirements | Submitted |
| System analysis and design | In progress |
| Implementation | Built and tested with stand-ins: simulator, contract, validation, streaming job (lake and SQL Server writer), dashboard, batch jobs, data quality, Airflow DAGs. **Not yet run on the real stack: see First run** |
| Testing, final presentation and reports | Not started |

Docker environment (V7.1): committed in this repository, with the smoke test and the isolated check stack described in `docs/dev-environment.md`.

---

*All sensor data is simulated. No personal or sensitive data is involved. SQL Server Developer edition is for development and demonstration only.*


