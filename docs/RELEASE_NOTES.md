# Release notes

## v8.6 (7 Dec 2026): the drain waits for every streaming query

Found by full run `manual__2026-12-06T21-34-22`: reconcile_lake showed 2,875 of 2,900 dead letters. The drain waited only for `serve_facts`, but rejected events travel reject, Kafka `iot.sensor.dlq`, then the `dlq` query, and reconcile started 1.3 s before the last dlq batch landed (defect 18).

Upgrade: follow "Installing a new build" in the README (replace the code, keep `data\lake`, `data\sim_runs`, `docs\testing\runs` and `.env`; then `docker compose build` and `up -d`). **Do not delete `data\lake\_checkpoints`**: without it the job re-reads the whole topic from the first message (the job now says so at start-up).

| Change | What changed | Decision |
|---|---|---|
| 1 | Drain: waits until every query's committed offsets equal its topic's end offsets, in two stages (raw, clean, late, reject, serve_facts on `iot.sensor.raw`; then dlq, serve_dlq on `iot.sensor.dlq`, whose end offsets are read only after reject has caught up). One 120 s limit (it was 180 s). Reports the time per path. On timeout: `E-RUN-003` naming every query still behind with its remaining messages; reconcile never starts on a partial drain. | D53 |
| 2 | Preflight: prints `streaming job catching up: N messages left` every 10 s while waiting; says `first batch still running (a first start on fresh checkpoints re-reads the whole topic)` instead of `no batch committed yet`; the wait is the DAG parameter `ready_wait_seconds` (default 120, whole seconds, 1 or more; `--ready-wait-seconds`, `FULL_RUN_READY_WAIT_SECONDS`) and is shown in the report. | D53 |
| 3 | Streaming job: with no checkpoint it logs once `no checkpoint found: reading iot.sensor.raw from the beginning (N messages)`, N = sum over partitions of end minus beginning offset. | D53 |
| 4 | README "Installing a new build" with the exact Windows steps. The zip no longer contains `docs\testing\runs` (and never `data\lake` or `data\sim_runs`); it still contains `data\reference`, which is committed code. | D53 |

Note on the path: the checkpoints are in `data\lake\_checkpoints`, not `data\checkpoints`.

## v8.5 (6 Dec 2026): lag grace instead of a warm-up

Upgrade: unzip over the old folder and restart Airflow (`docker compose restart airflow`); no image rebuild and **no checkpoint removal** are needed.

| Change | What changed | Decision |
|---|---|---|
| 1 | The 30 s warm-up of v8.4 is removed (simulator, manifest, reconciliation, report, DAG and settings are back to one measured window). | D52 |
| 2 | Lag KPI start-up grace: readings in the first 15 s after the simulator starts are not judged; the KPI is the highest reading after that; the report shows "Consumer lag in the first 15 s (startup, not judged)" and the median. `FULL_RUN_LAG_GRACE_SECONDS`, `--lag-grace-seconds`, DAG parameter `lag_grace_seconds`. | D52 |
| 3 | Preflight waits up to 120 s for a batch committed in the last 10 s (or a caught-up idle job), else fails with "the streaming job is still starting, try again in a minute". | D52 |
| 4 | Batch jobs: the Outcome column shows the job's last own line, not a WARN line or the progress bar; output is kept in order. | D52 |
| 5 | Checkpoints: nothing in the build, compose file or scripts deletes `data/lake/_checkpoints`; a test checks this. The batch numbers restarting at 0 came from the manual removal asked for in the v8.3 upgrade steps (the new shuffle-partition setting only reaches the stateful query through a fresh checkpoint). | D52 |

## v8.4 (6 Dec 2026): fixes from the first Airflow full run

The run matched every count and passed the batch jobs; only the lag KPI failed (7.25 s against 5 s) because of one reading in the first seconds. Upgrade: the scripts and DAGs are read from the project folder, so unzip over the old folder and restart Airflow (`docker compose restart airflow`) to load the changed DAG; no image rebuild is needed.

| Fix | What changed | Decision |
|---|---|---|
| 1 | Full run: a warm-up (default 30 s, `FULL_RUN_WARMUP_SECONDS`, `--warmup-seconds`, DAG parameter) at the same rate comes before the measured window. Reconciliation still counts every event; the manifest and the report count the warm-up events separately; the KPIs use only the measured window. | D52 |
| 2 | Report: the summary line reads "30 s warm-up, then 300 s at 500 events/s"; a row under the lag KPI shows the median lag (for context, no target). | D52 |
| 3 | `gold_backfill` and `compute_metrics` use the streaming job's Spark settings (4 shuffle partitions, progress bar off). | D52 |
| 4 | Report: the Outcome column shows each batch job's last log line, not the progress bar. | D52 |

## v8.3 (6 Dec 2026): fixes from the real-stack test of v8.2

Upgrade: `docker compose build dev pipeline monitor`, then stop the pipeline, remove `data/lake/_checkpoints` once (the new shuffle-partition setting only reaches the de-duplication query through a fresh checkpoint; the SQL writer skips rows that already exist), then `docker compose --profile pipeline up -d pipeline monitor`.

| Fix | What changed | Decision |
|---|---|---|
| 1 | `scripts/reconcile_run.py` no longer crashes (E-UNX-000, "no kernel matching timestamp[ns] and timestamp[us, tz=UTC]"): the window bounds take the column's own timestamp type. New tests run `reconcile()` on lakes with time-zone-free timestamps in ns, us and ms. | D51 |
| 2 | Streaming job: `spark.sql.shuffle.partitions` comes from `SPARK_SHUFFLE_PARTITIONS` (default 4, was Spark's 200) to bring micro-batch times back under their triggers. Declared in `.env.example`, compose and README. Not yet measured on the real stack. | D51 |
| 3 | `spark.ui.showConsoleProgress=false`: the progress bar no longer breaks the log lines or drops the `capstone-pipeline |` prefix. | D51 |
| 4 | The simulator exits 0 when every event is delivered. It returned the number of events sent as its exit code (15,000 events gave 152), which is what Docker Desktop flagged. Non-zero only when events are not delivered (E-DEP-005, exit 3). | D51 |

## v8.2 (6 Dec 2026): fixes from the first real-stack run

Upgrade: `docker compose build dev pipeline monitor init`, then `docker compose up -d`, then `docker compose --profile pipeline up -d pipeline monitor`. Recreate the dev container once (`docker compose up -d --force-recreate dev`) so it picks up its working folder.

| Fix | What changed | Decision |
|---|---|---|
| 1 | Dockerfile: the token-provider jar is now matched by its real artifact id (`spark-token-provider-kafka-0-10_2.13`); one mechanism (Maven into PySpark's `jars/`), no separate download, no `--jars` / `PYSPARK_SUBMIT_ARGS`; the image build fails if a required jar is missing or present twice (`scripts/spark_jars.py check`). Airflow needs no connector (no DAG reads Kafka through Spark; a test guards that). | |
| 2 | Start-up preflight loads the Kafka classes; a missing one is `E-CFG-006`, exit code 2. The pipeline runs under `scripts/supervise.py`: restarts after exit codes 1 and 3, never after 2. One `First batch committed: ...` line per query. | D49 |
| 3 | Monitor: no commits plus messages in the topic is no longer "lag 0, caught up" (lag not measured, down after 3 checks). New heartbeat file written by the job every 5 s; stale, stopped or missing means `streaming_job` down. | D44, D49 |
| 4 | `tests/integration/test_pipeline_kafka.py`: connector classes load, and a Kafka-to-lake run (valid events to `clean/`, invalid to `dlq/`) on the isolated test stack. | |
| 5 | `dev` service gets `working_dir: /workspaces/capstone`; all four project services can be built. | |
| 6 | `reconcile_run.py` no longer crashes on a layer that holds only `_spark_metadata`; it reports `FAIL ... found 0`. | |
| 7 | `reconcile_run.py` uses `argparse` (`--help`, optional manifest path); `E-CFG-002` / `E-CFG-003` unchanged. | |
| 8 | `KAFKA_STARTING_OFFSETS` default is now `earliest` (a restart before the first batch no longer skips events). | D48 |
| 9 | README First run (ps, logs, monitor, expected counts from the manifest), `E-CFG-006`, troubleshooting rows; this entry. | |
| 10 | Simulator option `--extra-field-pct` (`SIM_PCT_EXTRA_FIELD`, default 0): valid, on-time events at this share carry one extra key (`firmware`). The manifest counts them (`extra_fields_dropped`); `reconcile_run.py` has a new row `extra fields dropped`; one shared rule (`src/data_quality/extra_fields.py`) is used by `compute_metrics` and the reconciliation. Default behaviour is unchanged. | D45 |
| 11 | Dashboard: the "Rejected share" description now says the injected share is about 2% by default (malformed + out of range), not 3%. Measured: 1,225 rejects in 60,611 messages = 2.0% (run `20261206-144445-23c750`, 500/s). | D40 |
| 12 | Document and diagram titles carry no version number; the version is in the status line and here. `docs/design/README.md` status is "as built (container v8.2)". | D46 |
| 13 | System Analysis, Architecture Design, Requirements and Baseline describe the system as built; no decision needs team approval (decision log updated). | D47 |
| 14 | Automated full run: `scripts/full_run.py` and the DAG `iot_full_run` (default 300 s at 500 events/s) run preflight, baseline, simulate, drain, two reconciliations, the batch jobs and the KPIs, and write `report.md` / `report.json` to `docs/testing/runs/full/<run id>/`. | D50 |
| 15 | Batch automation: DAG `iot_batch_cycle`; every batch job runs through `scripts/run_batch_job.py`, which records it (JSON, day summary, new table `ops.batch_job_run`). Run `python scripts/init_db.py` once to create the table. | D50 |

Also: one existing test no longer depends on the machine's time zone.

**Not verified:** the image was not built (no Docker and no Maven Central access where this was built), so the Maven step, the jar check and the real Kafka integration test have not run. The preflight and the supervisor were tested on a real JVM and real processes; everything else with stand-ins. The acceptance sequence in the request is the real test.

## v8.1 (6 Dec 2026): consumer lag and uptime

| Area | New | Decision |
|---|---|---|
| Monitor | `scripts/monitor.py` and the `monitor` service (profile `pipeline`): checks Kafka, SQL Server and the streaming job every 10 s (`MONITOR_INTERVAL_SECONDS`) | D43, D44 |
| SQL Server | `ops.health_check` (`004_health.sql`); lag goes to `ops.pipeline_metric` as `consumer_lag_messages` and `consumer_lag_ms`; the setup check also requires the new table | D43, D44 |
| Dashboard | The "not measured" note is replaced by a consumer lag panel (red above 5 s) and an uptime-per-component bar gauge (green from 99 %) | D40 |
| Tests | 23 new tests for the monitor (fake Kafka, fake SQL Server, hand-made checkpoints). One existing test no longer depends on the machine's time zone. | |
| Open points | P-08 and P-10 are built; they are measured for real only in the soak test | |

**Note.** v8.1 was rebuilt from the v8.0 package after the working files of an earlier v8.1 draft were lost; nothing from that draft is missing. **Not verified:** the monitor has not run against a live Kafka or SQL Server.

## v8.0 (4 Dec 2026): serving layer, dashboard, batch jobs

| Area | New | Decision |
|---|---|---|
| SQL Server | DDL for `dw` and `ops` (`src/serving/sql`), applied by `scripts/init_db.py` together with the reference data | D39 |
| Streaming job | Writes clean and late facts and dead letters to SQL Server, one transaction per micro-batch; a retried batch changes nothing; 1-minute site and device aggregates are updated from the inserted rows; `SERVING_ENABLED` switch | D39 |
| Dashboard | Generated Grafana dashboard with the KPI thresholds, provisioned automatically | D40 |
| Batch jobs | `gold_backfill` (replay lake to SQL), daily counters, Great Expectations checks on the lake and SQL checks, three Airflow DAGs | D41 |
| Checks | `scripts/smoke_sql.py` proves the SQL layer on the real server | D42 |
| Tests | 44 new tests (604 passed, 1 skipped in total): SQL writer with a recording stand-in, SQL path end to end from files, dashboard, batch jobs, DAG source | |

**Not verified:** no SQL Server, Grafana, Airflow or Kafka was available where this was built. The T-SQL parses and the logic is tested with stand-ins; the first run on the real stack (README, "First run") is the real test.

## v7.5 (earlier)

Built from v7.3 (v7.4 and v7.5 were delivered in sequence; this file covers both). Purpose: make the modules, the settings and the documents describe one system. The decisions behind each change are in `docs/decisions/decision_log.md`.

## Changes in v7.5 (after the team review of the decision workbook)

| Area | Change | Decision |
|---|---|---|
| Device names | Sites `S01` to `S05`; devices named by site, sensor type and number: `S01T01` to `S05P25`; 25 of each type per site. The type letter is a column in `sensor_types.csv`, and the loader rejects a device whose name does not match its site and type. | D17, D18, D19 |
| Error logs | Old incident files are deleted: the newest 50 are always kept, older ones after 30 days | D35 |
| Simulator | The late delay follows `EVENT_WATERMARK` (watermark + 60 s) and must be longer than it; the manifest counter is named `duplicates_dropped`, like the metric | D33 |
| Names in documents | No personal names in project documents; approvals are recorded by date and role | D38 |

## What changed in v7.4

| Area | Before (v7.3) | Now (v7.4) | Decision |
|---|---|---|---|
| Reference data | JSON registry in `config/`, units and ranges hard-coded in three places | `data/reference/*.csv`, read by every module; contract schema generated from it | D17 |
| Fleet | Random IDs such as `DEV-3717-SITE01`; every device sent every sensor type | sites `S01` to `S05`; 100 devices per site, 25 per sensor type; names such as `S01T01` (site, type letter, number); one sensor type per device | D18, D19 |
| Validation | Python and Spark disagreed on order and on null versus missing | One ordered rule list; 346 payloads give identical results in both | D21 |
| New check | none | `SENSOR_TYPE_MISMATCH` (an event whose sensor type is not the device's) | D21 |
| Time | `ingest_ts` = processing time; late = age against the wall clock | `ingest_ts` = Kafka append time; late = ingest minus event time over the watermark | D22 |
| Settings | `EVENT_WATERMARK` and `EVENT_MAX_AGE_SECONDS` for one idea | `EVENT_WATERMARK` only | D22 |
| De-duplication | State grew without limit | Bounded by the watermark | D23 |
| Lake | Flat folders, no partitions, different path in Airflow | Baseline layout and partitions; same path in every container | D24 |
| DLQ | Written twice from one query | One writer to the topic, then persisted; baseline columns plus a plain message | D27 |
| Triggers | Default (as fast as possible) | 2 s latency path, 10 s file sinks | D26 |
| Streaming job | Started by hand | Compose service `pipeline`, restarts on failure | D32 |
| Simulator | Random device, faults not injected | Round-robin devices, 2/1/1/1 % faults, run manifest, `reconcile_run.py` | D33 |
| Topics | Producer timestamps | Append-time timestamps, enforced on existing topics too | D22 |
| Repository | No `.gitignore`, `.editorconfig`, `.gitattributes` | Added | D36 |
| Docs | Diagrams missing | `docs/design/` (7 diagrams, syntax-checked), decision log | D37 |

## Move an existing `.env` and data

1. Open your local `.env` (save it as UTF-8 without BOM). Delete: `DEVICE_REGISTRY_PATH`, `PARQUET_ROOT`, `EVENT_MAX_AGE_SECONDS`, `SIM_DEVICES`, `SIM_SITES`. Set `SIM_PCT_LATE=2` (or delete the `SIM_*` lines to use the defaults). The names that replace them are in `.env.example`.
2. Delete the old data from v7.3 (`data/raw`, `data/clean`, `data/late`, `data/dlq`, `data/checkpoints`). The new layout lives under `data/lake`; old checkpoints do not match it.
3. Recreate the stack so Airflow gets the new mount: `docker compose up -d --force-recreate`.
4. Run `python scripts/create_topics.py` once. It sets append-time timestamps on the topics that already exist.
5. Start the job with `docker compose --profile pipeline up -d pipeline`.

The dev image did not change; no rebuild is needed.

## Not verified

- The Docker build and a run with a real Kafka broker. The streaming chain was tested end to end from files (raw, clean, late, DLQ, DLQ persister); only the Kafka source and sink were replaced.
- `create_topics.py` against a live broker (the admin calls exist in the pinned client; the script itself was not run against one).
- Throughput, latency and the two-hour soak.
- The serving layer, aggregation, Airflow DAGs and Great Expectations suites are designed (D28 to D31), not built.

## Test results

Measured in a sandbox with PySpark 4.2.0 (v8.6): **737 passed, 3 skipped, 0 failed** (740 tests; the 3 skipped are the opt-in Kafka integration tests, which need a broker). Re-run in the dev container before submission and update this line.
