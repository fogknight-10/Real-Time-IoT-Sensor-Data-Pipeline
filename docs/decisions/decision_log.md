# Decision Log

Real-Time IoT Sensor Data Pipeline, DEPI Wave 5, Team #1. Status date: 7 Dec 2026 (container v8.6). The team confirmed on 6 Dec 2026 that the build is as recorded in D39 to D44 and that no team approval is needed for any decision.

This log is the system of record for decisions. It replaces three numbering schemes that had grown apart (see section 5). Decisions D01 to D15 keep the baseline numbers. New decisions start at D16.

**Status key.** *Closed and built*: decided, implemented and covered by tests. *Closed, design only*: decided, to be built in the implementation milestone. *Open*: cannot be decided without evidence or later work.

## 1. Rule for resolving conflicts (D16)

When two sources disagree, the higher one wins, unless it is technically unsound; then the lower one is changed and the reason is written down here.

1. Requirements document (submitted 19 Oct) and the approved decisions D01 to D15.
2. Planning document KPI table (approved 17 Oct).
3. System Analysis and Architecture Design drafts (due 6 Nov).
4. Baseline entries marked Proposed.
5. Whatever the code happens to do.

The baseline is changed first, then the code and the documents (baseline change rule).

## 2. Review of D01 to D15 (approved)

| ID | Decision | Status | Note |
|---|---|---|---|
| D01 | Kafka, PySpark, Parquet, SQL Server, Airflow, Great Expectations, Grafana | Valid | Hadoop and a separate Spark service are not part of it (D30) |
| D02 | Parquet data lake | Valid, built | Layout fixed by D24 |
| D03 | Great Expectations on stored clean Parquet and SQL tables; Spark keeps per-event checks | Valid, built | Suites built (D41) |
| D04 | Grafana | Valid | Wireframes in `docs/design/06` |
| D05 | Watermark 2 minutes; late events to a separate path, corrected by `gold_backfill` | Valid; mechanism D22, late rows reach the aggregates at once (D39) | Closed |
| D06 | event_id is a producer UUID | Valid, built | Contract fixes it at 36 characters |
| D07 | site_id matches the device's registered site | Valid, built | `SITE_MISMATCH` |
| D08 | ISO 8601 UTC with Z; reject more than 5 s in the future | Valid, built | Python and Spark agree on 346 test payloads |
| D09 | Ranges and units (temperature -40 to 85 °C, humidity 0 to 100 %, CO2 0 to 5,000 ppm, power 0 to 5,000 W) | Valid, built | Read from `data/reference/sensor_types.csv`; the baseline dictionary row `C` is corrected to `°C` (D20) |
| D10 | Unknown sensor types and missing or null required fields go to the DLQ | Valid, built | Every rejection, not only these, goes to the DLQ (D27) |
| D11 | Extra fields dropped and counted | Valid, built; counted daily by `compute_metrics` (D41) | Closed |
| D12 | Kafka raw topic 7 days; raw Parquet kept for the project | Valid, built | `create_topics.py` enforces 7 days |
| D13 | KPIs approved as written | Valid | Baseline v1.1 section 13 carries the Planning table |
| D14 | Feature freeze 23 Nov, build tasks done by 22 Nov | Met: the serving layer was built as D39 | Closed |
| D15 | Test plan drafted in design weeks, finalized in Iteration 4 | Valid | 740 automated tests in the v8.6 test run (737 passed, 3 skipped: the opt-in Kafka integration tests) |

## 3. New decisions

### D17 One source for reference data (closed and built; redesigned after review)
**Decision.** Sites, sensor types and devices are defined only in `data/reference/{sites,sensor_types,devices}.csv`. The simulator, both validators, the Spark job, the contract schema and the SQL seed load read them. The JSON registry files and the `SIM_DEVICES` and `SIM_SITES` settings are removed. `sensor_types.csv` also holds the one-letter code used in device names.
**Review feedback.** The team asked for the device list to be redesigned "based on the first concept". I read this as the concept written under D18: the 100 devices of a site are split equally over the sensor types, and the name shows the type. D18 and D19 now do that. **To confirm:** if "first concept" meant something else, say so and this decision reopens.
**Check.** The schema is generated from the CSV files and a test fails if they differ. The loader checks every row and names the file and line of any mistake.

### D18 Fleet and device model (closed and built; redesigned after review)
**Decision.** 5 sites, 100 devices each, 500 devices. Each site has 25 devices of each of the four sensor types. Each device has exactly one sensor type. Devices send in turn, interleaved (sensor 01 of every site and type, then sensor 02, and so on), so no type or site is sent in a block. An event whose sensor type differs from its device's is rejected as `SENSOR_TYPE_MISMATCH`.
**Why.** System Analysis section 4.2 and `dim_device` give one sensor type per device. The earlier rule (device number n has type (n-1) mod 4) gave the same split but hid the type inside a number; the team asked for names that show it (D19).

### D19 Identifiers (closed and built; redesigned after review)
**Decision.** Sites `S01` to `S05`. Devices are named by site, sensor type and number: `S01T01` is site S01, Temperature sensor 01. Letters: `T` temperature, `H` humidity, `C` CO2, `P` power; numbers 01 to 25 within a site and type, so `S01T01` to `S05P25`. Patterns: `^S\d{2}$` and `^S\d{2}[A-Z]\d{2}$`. The letters live in `sensor_types.csv`.
**Why.** The team wants a device name that tells a person where the sensor is and what it measures. In DLQ records and dashboards that saves a lookup.
**Trade-off.** The name carries the site and the type, so a device moved to another site, or given another type, needs a new device ID and the old one is retired. That fits physical sensors that stay in one place. To keep the name honest, the loader rejects any device whose name does not start with its site and type letter, so the name can never disagree with the data.
**Changed from before.** `dev-0001` and `site-01` (System Analysis, fixtures) are replaced; the System Analysis and Architecture documents must be edited to match.
**Assumptions to confirm.** `C` for CO2 and `H` for humidity; site code `S01` (not `site-01`) so the device name and the site ID use the same spelling.

### D20 Units (closed and built)
**Decision.** The temperature unit is `°C`, as approved in D09 and the Requirements event data table. It lives only in `sensor_types.csv` (UTF-8) and nowhere in code; all Python source stays ASCII.
**Consistency check (requested in review).** Verified in the repository: the CSV, the generated schema, the fixtures, the README and the diagrams all say `°C`; no source file has a non-ASCII character or a unit literal (tests `test_consistency.py` and `test_decision_consistency.py`). **Outside the repository:** the baseline unit dictionary row still says `C` and must be corrected (baseline change list, item 4).

### D21 Reason codes and order of checks (closed and built)
**Decision.** The catalogue is the one in System Analysis section 5.3 plus `SENSOR_TYPE_MISMATCH`, `SCHEMA_VALIDATION_ERROR` and `PROCESSING_ERROR`. The first failing check decides the code, in this order: INVALID_JSON, WRONG_TYPE (not an object), MISSING_FIELD, NULL_VALUE, WRONG_TYPE (field type), BAD_EVENT_ID, SCHEMA_VALIDATION_ERROR, BAD_TIMESTAMP, FUTURE_TIMESTAMP, UNKNOWN_SENSOR_TYPE, UNKNOWN_DEVICE, SITE_MISMATCH, SENSOR_TYPE_MISMATCH, UNIT_MISMATCH, OUT_OF_RANGE. `PROCESSING_ERROR` is only for a failure inside the job.
**Why.** The Python validator and the Spark job disagreed on the order and on null versus missing; the baseline used a third set of names. One catalogue with one order is the only way both can match.
**Check.** `test_validator_parity.py`: 346 payloads (every single fault and every pair of independent faults) give the same code in Python and Spark, and the pair result is the earlier check.
**Baseline change.** Baseline v1.1 carries the 15 codes and this order in section 9.
**Review outcome (decide).** Keep the System Analysis names. Both name sets are equally clear, so the choice is about cost: keeping them means editing ten rows in one baseline table; switching would rename eleven codes in the validators, the Spark job, the simulator manifest, hundreds of test lines, the fixtures and the README. Recommendation added: seed a small `ops.reason_code` table (code, check order, plain message) from `REASON_MESSAGES` when the SQL layer is built, so dashboards show the same messages and never hard-code them.

### D22 Time rules (closed and built)
**Decision.** `ingest_ts` is the Kafka message timestamp; the topics use broker append time. An event is late when `ingest_ts - event_ts` is longer than the watermark (2 minutes). The watermark is one setting, `EVENT_WATERMARK`; it is also the deduplication window and the future aggregation watermark. `EVENT_MAX_AGE_SECONDS` is removed.
**Why.** Architecture proposal I-2 and its "For Team" list already say this. Measuring against the wall clock made the same replayed event land in `clean` the first time and `late` the second. The Requirements document says the watermark changes only by pull request with test evidence, so there must be one setting, not two.
**Consequence.** `create_topics.py` sets `message.timestamp.type=LogAppendTime` on the raw and DLQ topics, also on topics that already exist. This sharpens D05 (late events are classified by Kafka ingest time).
**Review outcome (checked for performance and data consistency).** Keep. Measured on a single core in the build environment: the full ordered validation costs about 22 microseconds per event, about 45,000 events per second; the 1,000 events/s peak uses about 2% of one core. Estimated de-duplication state: 500 to 1,000 events/s over a 2-minute window is 60,000 to 120,000 ids, a few megabytes. The rule is stateless and does not depend on how far behind the job is, so a backlog cannot turn on-time events into late ones. Two consistency rules were added: a duplicate that arrives after the watermark is classified late and is not de-duplicated in `clean`, so `gold_backfill` and the serving load must skip any late row whose `event_id` is already in the fact table (P-06); and a device whose clock is more than 2 minutes slow will always be late, which is the intended result.

### D23 De-duplication (closed and built; long-run check pending)
**Decision.** `dropDuplicatesWithinWatermark(["event_id"])` on on-time events only. Late events are not de-duplicated; the serving `MERGE` on `event_id` (D29) removes any repeat.
**Why.** `dropDuplicates` on `event_id` alone keeps every id for ever. The within-watermark form lets Spark forget ids once the watermark passes. The 2-hour soak test must confirm that the state stays flat.
**Consistency check (requested in review).** Verified: code, docstring, README, diagram 04 and this log all say "within the watermark, on-time events only"; no call to plain `dropDuplicates` remains.

### D24 Lake layout and paths (closed and built)
**Decision.** Root `LAKE_ROOT` (default `/workspaces/capstone/data/lake`). Layers `raw`, `clean`, `late`, `dlq` (and `gold` later), each in `sensor_events/`; checkpoints in `_checkpoints/`. Partitions: `raw` by `ingest_date`, `clean` and `late` by `event_date`, `dlq` by `received_date`. Columns follow baseline section 11. Every container that reads the lake mounts the repository at `/workspaces/capstone`.
**Why.** The baseline layout is more precise than the Architecture draft (`dt=`, `late_events`, `dead_letter`). Spark's file sink writes absolute file paths into its metadata; the Airflow container used `/opt/airflow/project`, so a Spark read there would have failed.
**Check.** `test_consistency.py` (mounts and paths) and `test_pipeline_end_to_end.py` (folders, partitions, columns).
**Consistency check (requested in review).** Verified by test: the compose default, the pipeline default, the reconciliation script, the README and `.env.example` give the same root; folder and partition names agree between the code, the README and `docs/design/02`; all three containers that read the lake mount the repository at the same path.

### D25 Streaming query inventory (closed and built)
**Decision.** One Spark application, local mode: `raw` (Parquet), `clean`, `late`, `reject` (DLQ topic), `dlq` (persist). Planned: `aggregate` and the SQL writers. Parquet outputs use the native file sink, which is exactly-once.
**Why.** The Architecture draft names four queries and "batch-based file names". The native sink gives the same repeat-safety without custom code. The Kafka sink is at-least-once, so everything downstream of the DLQ topic is idempotent (D27).

### D26 Trigger intervals (closed and built)
**Decision.** 2 seconds for the latency path (DLQ topic and, later, the SQL writers); 10 seconds for Parquet file sinks.
**Why.** The latency KPI (p95 at most 10 s) concerns Kafka to SQL Server only. A 2-second trigger on file sinks would write five times as many small files for no KPI benefit.

### D27 Dead-letter design (closed and built)
**Decision.** Rejected events are written once, to the DLQ topic, as JSON with: `reason_code`, `reason_message`, `event_id`, `raw_payload` (cut at 20,000 characters, with `payload_truncated`), `kafka_partition`, `kafka_offset`, `received_ts`, key `device_id`. A persister query writes the topic to `dlq/` Parquet; a SQL writer (built by D39) inserts into `ops.dlq_event`, skipping rows whose `(kafka_partition, kafka_offset)` already exists. `ops.dlq_event` gains `reason_message`.
**Why.** One writer makes the topic the single record and every copy repeat-safe. Cutting the payload keeps one oversized message from failing the Kafka write. The field names follow the baseline table, not the Architecture draft's `original_payload` and `reason_detail`.
**Review outcome (decide).** Keep one writer and a persister. Compared with two direct writers (a copy can fail while the other succeeds, so the two stores disagree) and with writing the DLQ only to Parquet and SQL from `foreachBatch` (no topic to watch live, and a SQL outage would stop the validation query). The topic is the single record; the Parquet and SQL copies are repeat-safe because each is keyed by partition and offset. Refinement: in SQL use an insert that skips existing keys instead of `MERGE` (see D29).

### D28 Aggregates (closed; mechanism replaced by D39)
What is stored stands; how it is written is D39.
**Decision.** 1-minute windows, in two tables: `dw.agg_sensor_1min_site` (per site and sensor type) and `dw.agg_sensor_1min_device`. The baseline `agg_sensor_5min` is withdrawn.
**Why.** The approved Requirements ask for per-minute, per-site aggregates; the Architecture draft adds per device. Sites always group by sensor type, because averaging temperature with CO2 means nothing.
**Review outcome (decide).** Keep both tables, in two priorities. The site table (per site and sensor type) is required by the Requirements and is built first. The device table comes from the Architecture draft and is built second; if time is short before the freeze it is the first thing to drop. Volumes: the site table has 20 rows a minute (28,800 a day); the device table has 500 rows a minute (720,000 a day, 60,000 in the 2-hour soak). Both are small for SQL Server, and the extra Spark state is small, so the decision rests on value, not cost. The device table is not needed by any KPI; freshness per site can be read from the fact table.

### D29 Serving path (closed; mechanism replaced by D39)
What is stored stands; how it is written is D39.
**Decision.** Spark writes to SQL Server from `foreachBatch` through JDBC: a staging table, then `MERGE` on `event_id`. `dw.fact_sensor_reading` gains `served_ts`. The Microsoft JDBC driver is added to the dev image.
**Why.** The KPI measures Kafka ingest time to the moment a row is queryable, p95 at most 10 s. A scheduled Airflow load cannot meet it. Without `served_ts` the KPI cannot be measured at all, and the baseline fact table has no such column.
**Review outcome (impact analysis and decision).** Keep JDBC from `foreachBatch`, with these changes:
1. **Fact table: insert, not `MERGE`.** Facts are never updated, so write the micro-batch to a staging table and run one `INSERT ... WHERE NOT EXISTS` on `event_id`. It is simpler, faster and avoids the known concurrency problems of `MERGE`. Use `MERGE` (or delete and insert by window, in one transaction) only for the aggregate tables and `ops.dlq_event`, where rows are updated.
2. **`served_ts` is set by SQL Server** (a default of the server's UTC time), so the latency KPI uses the broker's clock and the database's clock on the same host and no clock from Spark.
3. **Latency budget (estimate, to be measured in P-03):** waiting for the 2-second trigger 1 s on average, validation about 0.1 s for a batch, JDBC write about 0.3 to 1 s. That gives a median of 2 to 3 s and a 95th percentile of about 4 to 6 s, inside the KPI (median 5 s, 95th percentile 10 s).
4. **Bound the batch:** set `maxOffsetsPerTrigger` so a backlog cannot make one write take longer than the trigger; if the write regularly takes more than 2 s, raise the trigger to 5 s (still inside the KPI).
5. **Driver:** add the Microsoft JDBC driver to the dev image (it is downloaded from Maven in the image build already) and turn on its bulk-copy option for batch inserts.
Alternatives rejected: an Airflow load (shortest schedule is a minute, so it cannot meet the KPI), and a Kafka Connect sink (a seventh service to run and monitor).

### D30 SQL names (closed and built)
**Decision.** Schemas `dw` and `ops`; snake_case; `dim_`, `fact_`, `agg_` prefixes; database `iot_capstone`. The Architecture draft's `iot.*` names are replaced. Hadoop and a separate Spark service are out of scope; Spark runs in local mode in the dev container.
**Why.** The baseline has keys, types and conventions for these tables; the draft only has names.
**Consistency check (requested in review).** Verified: the database name `iot_capstone` is the same in compose, `.env.example` and the Grafana data source; table names agree between this log, the README and `docs/design/02` (the ER diagram omits the `dw.` and `ops.` prefixes; a note was added there).

### D31 Pipeline counters (closed and built)
**Decision.** `ops.pipeline_metric` is filled by a batch job that compares the raw, clean, late and DLQ layers (extra fields dropped, duplicates dropped, late events). The streaming job does not count.
**Why.** Counting inside a stream is hard to make exact; the raw layer holds every message, so a batch comparison is exact and repeatable. Completes D11.
**Consistency check (requested in review).** Found and fixed: the simulator manifest called the counter `duplicates_suppressed` while the metric table calls it `duplicates_dropped`; both now say `duplicates_dropped`. Found and closed by D45: the simulator can now inject extra fields (`--extra-field-pct`), so `extra_fields_dropped` is checked end to end.

### D32 The streaming job is a service (closed and built)
**Decision.** Compose service `pipeline` (profile `pipeline`), `restart: on-failure:5`. Start: `docker compose --profile pipeline up -d pipeline`.
**Why.** The recovery KPI (60 s after a restart) cannot be met by a job started by hand. The profile keeps `docker compose up` and the isolated test stack from starting it before topics exist.

### D33 Fault injection and reconciliation (closed and built)
**Decision.** The simulator damages 2% late, 1% duplicate, 1% malformed, 1% out of range (System Analysis 4.3; `.env.example` said 1% late, now corrected). It writes a manifest of what Kafka confirmed. `scripts/reconcile_run.py` compares the manifest with the DLQ, late and clean layers.
**Why.** The DLQ KPI is "100% of injected invalid events captured". That can only be shown against a record of what was injected.
**Consistency check (requested in review).** Verified: the defaults 2/1/1/1 % are the same in the simulator, `.env.example`, compose, the README table and this log. Found and fixed: the late delay was a fixed 180 s while the watermark is a setting; it now defaults to the watermark plus 60 s and the simulator refuses a value that is not longer than the watermark, because such events would not be late and the manifest would be wrong.

### D34 Error policy (closed and built)
Three treatments: bad data to the DLQ; operator problems stop with a coded message (exit 2 or 3); unexpected errors print a reference and save details (exit 1). Codes are append-only. See README "Errors and what to do".
**Review outcome (checked).** 39 tests cover the policy and the catalogue; nine failure scenarios were run by hand. Decision: closed. Known limit: Spark and Kafka failures are recognised by message text, which can change with versions; unmatched failures still print a reference and save details. The live drill (P-01) is the check; update the patterns with what it shows.

### D35 Error log location (closed and built)
`logs/errors/`, one file per incident, reference number on screen, `logs/` ignored by git.
**Review outcome (checked and decided).** Closed, and retention is now built: the newest 50 files are always kept and older files are deleted after 30 days (two tests). Open point P-09 is done.

### D36 Text encoding (closed and built)
UTF-8 without BOM, LF line endings, ASCII Python source. `.editorconfig`, `.gitattributes` and a hygiene test enforce it; `.ps1` files keep CRLF.
**Review outcome (checked).** No BOM and no Windows line endings in the repository (`.ps1` keep them on purpose); Python source is ASCII. Decision: closed. A `.env` saved on Windows may get a BOM; the hygiene test skips `.env` because it is a local file, so tell teammates to save it as UTF-8 without BOM.

### D37 Decision numbering (closed)
Master IDs are those in this file. Section 5 maps the older labels.
**Review outcome (checked).** Closed. The old labels map to the new IDs in section 5.

### D38 No personal names in project documents (closed)
**Decision.** Project documents do not contain personal names. Approvals and owners are recorded by role and date, for example "approved by the team on 3 Nov".
**Why.** The team's instruction in the review (open point P-13). It replaces the earlier plan to record names in this log.

### D39 Serving implementation (closed and built; supersedes the mechanism of D28 and D29)
**Decision.** The streaming job writes to SQL Server from the driver with pyodbc, in `foreachBatch`, one transaction per micro-batch: stage the rows in a temporary table, insert the facts whose `event_id` is new (keeping the inserted rows with `OUTPUT`), then add only those rows to the 1-minute site and device aggregates (`reading_count`, `sum_value`, minimum and maximum; `avg_value` is computed). Late events are written the same way, flagged `is_late`, and set `last_corrected_at` on the window they correct.
**Why.** Facts are inserted only if new and aggregates change only for inserted rows, so running a batch twice (a Spark retry) changes nothing. No JDBC driver and no change to the dev image are needed (pyodbc and the ODBC driver are already there), and there is no second stateful Spark aggregation or watermark to tune. This replaces the Spark JDBC route of D29 and the streaming windowed aggregation of D28; their decisions about what is stored (two 1-minute tables, `served_ts`, insert instead of `MERGE`) stand.
**Consequence for D05.** Late events reach the aggregates immediately, not only when `gold_backfill` runs; the late layer is still kept separately.
**Verification.** Tested with a recording stand-in (order of statements, retries, missing reference data) and with every statement parsed as T-SQL, and end to end from files. Then run on the real stack in the full run of 6 and 7 Dec 2026; `python scripts/smoke_sql.py` checks the retry case on the real tables.

### D40 Dashboard as code (closed and built)
**Decision.** The Grafana dashboard is generated (`grafana/build_dashboard.py`) and provisioned from `grafana/dashboards/`. It shows freshness per site, throughput, latency median and 95th percentile, rejected share, rejected events by reason, average value by site, events per minute, late events and corrected windows, and the latest rejected events. KPI thresholds are the Planning values. Consumer lag and uptime are measured by the monitor service (D43, D44).
**Verification.** Every query parses as T-SQL and uses only tables in the DDL; the data source and thresholds are tested. **Not opened in Grafana.**

### D43 Consumer lag measurement (closed and built; closes P-10)
**Decision.** A separate `monitor` service (`scripts/monitor.py`, profile `pipeline`) measures consumer lag every `MONITOR_INTERVAL_SECONDS` (default 10). It reads the offsets the streaming job last committed from the `serve_facts` checkpoint folder, reads the newest offsets from Kafka, and reports two numbers per check: messages waiting, and how many seconds the oldest waiting message has waited (its Kafka append time against now). Both go to `ops.pipeline_metric` as `consumer_lag_messages` and `consumer_lag_ms`. The KPI (5 s) is the second number; the dashboard shows it as a stat panel that is red above 5 s.
**Why.** The streaming job does not count (D31) and Spark's progress events are not available outside the job. The committed checkpoint is exactly the position the job has finished, so lag is measured from the outside and keeps working when the job is stuck, which an in-job counter cannot do. It replaces the recommendation to use the progress events and `ops.pipeline_run`.
**Correction in v8.2.** In the first real run the job was dead, nothing was committed, and the monitor reported lag 0 and "caught up" because no partition had a committed offset to measure from. With no committed batch and messages in the topic the lag is now *not measured* (it is never 0), see D49.
**Verification.** Tested with a fake Kafka, a fake SQL Server and hand-made checkpoint folders. **Not run against a live Kafka.** The checkpoint format (last line of `offsets/<n>` holds `{topic: {partition: offset}}`) is Spark's; check it once with `python scripts/monitor.py --once` while the job runs.

### D44 Uptime measurement (closed and built; closes P-08)
**Decision.** The same monitor checks three components every cycle and writes one row each to `ops.health_check`: `kafka` (the broker answers and the topic's offsets can be read), `sql_server` (a login works) and `streaming_job` (alive and keeping up; alive and keeping up are defined in D49). Uptime per component is the share of minutes in the last 2 hours in which every check passed; a minute without any check counts as down. The dashboard shows it as a bar gauge that is green from 99 %.
**Why.** Docker health checks say a container is running, not that the job is processing. Counting minutes instead of rows keeps the number correct if the interval changes and makes a stopped monitor visible as downtime. If SQL Server is down the monitor keeps the results in memory (up to 5,000) and writes them with their original times when it returns, so the outage appears in the uptime figure.
**Verification.** As D43. The 99 % KPI over 2 hours can only be shown by a real 2-hour run (soak test).

### D45 Extra-field injection (closed and built; closes the open item in D31)
**Decision.** The simulator gets `--extra-field-pct` (environment `SIM_PCT_EXTRA_FIELD`, default 0, validated like the other percentages). It is independent of the fault plan: a valid, on-time event chosen at this share gets one extra key, `"firmware": "sim-1.0"`. Malformed, out-of-range, late and duplicate events never carry it. The run manifest counts these events under the tag `extra_field` and `expected_after_pipeline` gains `extra_fields_dropped` (they still count in `valid_unique_events`). `scripts/reconcile_run.py` has a row `extra fields dropped` that counts raw rows of the run window whose `raw_payload` has a key outside the seven contract fields. The rule is one shared function used by `src/batch/metrics.py` and by `reconcile_run.py`.
**Why.** Without injected extra fields the counter behind D11 could not be checked end to end. A default of 0 keeps every existing run unchanged.
**Verification.** Unit tests for the share, for valid-only injection, for the manifest count and for the reconciliation row (passes on a hand-made lake, fails when a count is off).

### D46 Version labels (closed)
**Decision.** Document titles, README headings and diagram titles carry no version number. The version appears once, in the status line under the title (in this log: the line under the heading), and in `docs/RELEASE_NOTES.md`.
**Why.** A number in a title is wrong as soon as the next build is made, and it was wrong in several documents at once.

### D47 Design documents as built (closed)
**Decision.** On 6 Dec 2026 the System Analysis, Architecture Design, Requirements and Baseline were updated to describe the system as built. The Test Report has no sign-off block. Approvals are recorded by role and date (D38).
**Why.** The team's instruction of 6 Dec 2026: the submitted documents must match the container.

### D41 Batch jobs and data quality (closed and built)
**Decision.** `gold_backfill` replays the valid events of the lake (clean and late) through the same idempotent writer and then compares counts and sums with SQL Server. `compute_metrics` writes the daily counters to `ops.pipeline_metric` (raw rows, valid rows, late events, dead letters, duplicates dropped, extra fields dropped). `run_dq` runs Great Expectations on the clean and late layers (not null, unique, format, sets, units and ranges per sensor type, device site and sensor type, no event ahead of its ingest time) and five checks on the SQL tables, and writes `ops.dq_result`. Three Airflow DAGs run them from `/workspaces/capstone` (the path the lake was written from).
**Verification.** Tested on a hand-made lake and with recording stand-ins. Then run inside Airflow in the full run of 6 and 7 Dec 2026.

### D42 First run on the real stack (closed)
**Decision.** Before the demo the team runs, in this order: `python scripts/init_db.py`, `python scripts/smoke_sql.py`, `docker compose --profile pipeline up -d pipeline`, the simulator, then `python scripts/reconcile_run.py` and `python scripts/run_dq.py`. Anything that fails is reported with its error code and fixed; the failure goes into the test report.

### D48 Kafka starting offsets (closed; changes the default of `KAFKA_STARTING_OFFSETS`)
**Decision.** `KAFKA_STARTING_OFFSETS` defaults to `earliest` (it was `latest`). Allowed values are `earliest` and `latest`; anything else is `E-CFG-001`.
**Why.** Spark uses `startingOffsets` only while the checkpoint holds no offsets, and it holds none until the first batch is planned. With `latest`, any start or automatic restart before that point began at the newest offset and silently skipped everything sent in between (first real run: the job restarted five times while the simulator was sending). With `earliest` nothing is skipped; once a batch is planned the checkpoint decides and the setting no longer matters. Reprocessing is safe: SQL Server inserts only new `event_id`s and the lake de-duplicates inside the watermark; the raw layer is append-only by design.
**Consequences.** On a topic that already holds events (an earlier demo), the first start processes all retained events once (7 days of retention). For a clean demo, recreate the topics (`docker compose down -v`) or delete the topic data. Use `latest` only when old events must be ignored, and accept that events sent while the job is down are lost. With `latest` and an old backlog, the monitor shows `streaming_job` down ("no batch committed yet") until the first new event is processed.
**Verification.** The setting is read and validated in `starting_offsets()` and covered by tests; the effect on a real broker is checked by `tests/integration/test_pipeline_kafka.py` (reads from `earliest`) and the first-run acceptance sequence. **Not run against a live Kafka by the author.**

### D49 Start-up checks, failure handling and liveness (closed and built)
**Decision.**
1. *Preflight.* After the SparkSession exists and before any query starts, the job loads the Kafka connector classes (`KafkaSourceProvider`, `KafkaConfigUpdater`, `KafkaConsumer`, `GenericKeyedObjectPool`). A missing class is `E-CFG-006` (a configuration error, exit code 2). The same code is used if the error appears later as `NoClassDefFoundError` / `ClassNotFoundException` for a Kafka class.
2. *No restart on exit code 2.* Docker's restart policy cannot tell exit codes apart, so the pipeline service uses `restart: "no"` and runs under `scripts/supervise.py`, which restarts after exit codes 1 and 3 (up to 5 times, 5 s apart: the recovery KPI) and stops at once on exit code 2. The container then shows `Exited (2)` with the message in `docker compose logs pipeline`. A stop request (SIGTERM) is forwarded to the job and ends the run normally.
3. *First-batch line.* `First batch committed: <query> batch <n>, <rows> rows, end offsets <...>` is logged once per query when its first non-empty batch is seen.
4. *Heartbeat.* While the queries run, the job writes `LAKE_ROOT/_checkpoints/_heartbeat.json` every 5 s (atomic write; time, active queries, missing queries) and a final `stopped` heartbeat on shutdown. The monitor marks `streaming_job` down when the file is missing, stopped, older than `HEARTBEAT_STALE_SECONDS` (25 s) or when an expected query is not active. This does not depend on data arriving.
5. *Lag is never invented.* With no committed batch and messages in the topic, lag is *not measured* and counts as a stalled check; the job is marked down after 3 checks (30 s). With no committed batch and an empty topic the monitor says "waiting for the first message".
**Why.** First real run: a missing jar killed every query, `E-UNX-000` hid the cause, five restarts only repeated it, and the monitor said healthy for 30 minutes with 66,667 messages unread.
**Verification.** Unit tests for the preflight (against a real JVM without the jars: it refuses to start), the supervisor, the watcher, the heartbeat and the three monitor cases (no commits with messages, stale heartbeat, empty topic). The integration test `tests/integration/test_pipeline_kafka.py` checks the jars and a Kafka-to-lake run on the isolated test stack. **None of this has run on the real stack yet: the acceptance sequence of v8.2 is that run.**

### D50 Automated runs and recorded results (closed and built)
**Decision.** Two automations, both writing results to files that are committed with the project (`docs/testing/runs/`, `REPORT_ROOT`).
1. *Full run.* `scripts/full_run.py` and the Airflow DAG `iot_full_run` run the D42 sequence in eight recorded steps: `preflight`, `baseline`, `simulate`, `drain`, `reconcile_lake`, `reconcile_sql`, `batch_jobs`, `kpis`, then a report (`report.md`, `report.json`, one file per step). Default 300 s at 500 events/s with 1% extra fields and a 15 s lag grace (D52); the DAG takes the four values as parameters. A step after a failed start is recorded as skipped; the report task runs even after a failure. A KPI without data is reported as "not measured", never as met.
2. *Batch cycle.* The DAG `iot_batch_cycle` runs `load_reference`, `gold_backfill`, `daily_metrics`, `data_quality` and a report. Every batch job, in every batch DAG, runs through `scripts/run_batch_job.py`, which passes the exit code on and records the run in a JSON file, a day summary and `ops.batch_job_run`. A failure while recording is a warning and never changes the job's result.
**Why.** The team asked for the whole process to be automated and for the result of a run and of the batch jobs to be recorded for the capstone discussion. Airflow cannot control Docker, so it does not start the pipeline and monitor services: the first step checks that they run and prints the command when they do not. The streaming job stays a service (D32, D49), because a stream has no end that Airflow could mark as success or failure.
**KPIs in the report.** The Planning values (freshness 15 s, latency median 5 s and 95th percentile 10 s, consumer lag 5 s, uptime 99%) plus throughput of at least 95% of the configured rate. Freshness is the longest gap between served rows of a site in the run window; uptime is the share of monitor checks that passed in the window.
**Verification.** Unit tests with stand-ins for every step, the report and the recorder. The real-stack run of 6 and 7 Dec 2026 passed; the run reports are the evidence (`docs/testing/RUN_PROCEDURE.md`).

### D51 Spark settings for one machine, and the first-real-run fixes (closed and built)
**Decision.** (1) The streaming job sets `spark.sql.shuffle.partitions` from `SPARK_SHUFFLE_PARTITIONS` (default 4, at least 1); Spark's default of 200 gave 200 small tasks per stage in local mode and micro-batches of 5 to 12 s on a 2 s trigger. A stateful query keeps the value in its checkpoint, so a change reaches it only after `data/lake/_checkpoints` is removed. (2) `spark.ui.showConsoleProgress` is false, so the progress bar no longer breaks log lines. (3) `reconcile_run.py` converts the window bounds to the column's own timestamp type; the lake stores timestamps without a time zone and pyarrow cannot compare them with UTC bounds. (4) The simulator exits 0 when every event was delivered; it returned the number of events sent, which the command-line wrapper used as the exit code.
**Why.** Found in the real-stack run of 6 Dec 2026 (v8.2 build): latency above the design, broken log lines, one crash (E-UNX-000) and a Docker "Debug this Compose error" hint after good runs.
**Verification.** Unit tests for each item; a real Spark session test for the settings. The effect on batch time is **not yet measured on the real stack**: re-run the 500 events/s test after removing the checkpoints.

### D52 Lag KPI start-up grace, preflight readiness and batch outcome lines (closed and built)
**Decision.** (1) *Lag KPI start-up grace.* Consumer-lag readings in the first 15 s after the simulator's first event are shown but not judged against the 5 s target. The KPI "Consumer lag (highest after the first 15 s)" is the highest reading after that period; the report adds the line "Consumer lag in the first 15 s (startup, not judged): <value>" with the highest startup reading and its message count. The median lag (after the grace) is shown under the KPI for context, with no target. The period is `FULL_RUN_LAG_GRACE_SECONDS` (default 15), `--lag-grace-seconds` or the DAG parameter `lag_grace_seconds`; 0 judges every reading. The grace counts from the simulator's start time in the manifest, not from the baseline step, because the Airflow tasks between them take seconds. Nothing else about the run window changes: one simulator run, one manifest, one reconciliation, throughput and latency over the whole window. (2) *Preflight readiness.* "Services are up" also requires the streaming job to have committed a batch of `serve_facts` in the last 10 s, read from the modification time of its newest checkpoint commit file. The check waits up to 120 s and then fails with "the streaming job is still starting, try again in a minute". Spark writes no commit for a stream with nothing to read, so a caught-up idle job (nothing waiting in Kafka, a commit exists or the topic is empty) also counts as ready; without that exception the check could never pass before a run. (3) *Batch outcome.* The Outcome column shows the job's last own output line (plain line or INFO line). Warning lines (Spark `WARN`, Python warnings), Spark start-up notices and the progress bar are skipped; a failed job still shows its first `ERROR` line. The job's output is now kept in the order it was written (standard error is merged into standard output), so the last line is really the last thing the job printed. (4) *Checkpoints.* Nothing in the images, the compose file, the init service or the scripts deletes `data/lake/_checkpoints`; a test scans the code for it. A batch counter that starts again at 0 means the folder was removed by hand, as the v8.3 upgrade steps asked once.
**Why.** The first Airflow full run (v8.3 build) matched every count and passed the batch jobs; only the lag KPI failed, at 7.25 s against 5 s, from one reading 10 s after the simulator started. Every later reading was about 1.24 s, with three bumps to 3.24 s. The cause is the first micro-batch after an idle period. A warm-up before the window was built in v8.4 and withdrawn in v8.5: the grace keeps the whole run as one measured window and still shows the startup reading instead of hiding it.
**Verification.** Unit tests for the grace bounds (counted from the manifest), the report line, the configuration, the readiness waiting, the idle exception, the outcome line and output order, and the checkpoint scan. Not yet run on the real stack.

### D53 Drain waits for every query, in dependency order (closed and built)
**Decision.** (1) The full run's `drain` step waits until every streaming query has caught up, where caught up means its committed offsets (read from its checkpoint) equal the end offsets of its topic on every partition. Stage 1 is the queries on `iot.sensor.raw`: raw, clean, late, reject, serve_facts. Stage 2 is the queries on `iot.sensor.dlq`: dlq, serve_dlq. The DLQ end offsets are read only after reject has caught up, because reject writes to that topic, and they are read again on every pass, so growth is handled. One limit of 120 s (it was 180 s) covers the whole drain. A query with no checkpoint yet is not caught up, except that a topic with no message at all needs none (a stream with nothing to read writes no checkpoint). The step reports the time of each path. On timeout it fails with `E-RUN-003`, naming each query still behind and its remaining messages, and the reconciliations do not start. The preflight check of D52 uses the same per-query logic. (2) Preflight reports `streaming job catching up: N messages left` every 10 s while it waits, says `first batch still running (a first start on fresh checkpoints re-reads the whole topic)` when nothing is committed yet, and takes its wait from the DAG parameter `ready_wait_seconds` (default 120, a whole number of seconds, 1 or more; also `--ready-wait-seconds` and `FULL_RUN_READY_WAIT_SECONDS`); the value is shown in the report. (3) When the streaming job starts with no checkpoint it logs once `no checkpoint found: reading iot.sensor.raw from the beginning (N messages)`, where N is the sum over partitions of end offset minus beginning offset (the beginning is not 0 once retention has deleted old messages). (4) A new build replaces the code only: the zip holds no `data\lake`, `data\sim_runs` or `docs\testing\runs`, and the README gives the Windows steps (README, "Installing a new build").
**Why.** Full run `manual__2026-12-06T21-34-22` failed at reconcile_lake with 2,875 of 2,900 dead letters in the lake; every valid-event check matched. The drain waited only for serve_facts, but rejected events travel reject, Kafka topic `iot.sensor.dlq`, then the `dlq` query (10 s trigger). The last reject batch committed at 21:41:43, reconcile_lake started at 21:41:49.7 and the last dlq batch (36) landed at 21:41:51. This is defect 18 of the Test Report.
**Verification.** Unit tests: dlq still behind after reject is done, DLQ end offsets read only after reject (and growth), timeout message with query and count, all caught up with a time per path, a query without a checkpoint, preflight messages and the 10 s interval, the parameter, and the start-up line with and without a checkpoint. Not yet run on the real stack.

## 4. Open points

Priorities are the team's, from the review. Status after the build of 4 Dec. "Answer" is what the team wrote.

| ID | Point | Priority | Recommendation | Needs | Answer or status |
|---|---|---|---|---|---|
| P-01 | Live fault drill (Kafka stopped mid-run, topic recreated, connector missing) | M | Run once in the dev container before the freeze | Dev container | "ok" |
| P-02 | End-to-end run: simulator to lake, then `reconcile_run.py` | M | Run at 50, 500 and 1,000 events/s | Dev container | "ok" |
| P-03 | Throughput, latency, small files, five queries in one local session | M | Measure in the benchmark iteration; record the container limits | Benchmark | "ok" |
| P-04 | De-duplication state stays flat | M | Watch the state size during the 2-hour soak | Soak test | "ok" |
| P-05 | Serving layer: DDL, writer, `served_ts` | **H** | Built as D39 | Build | **Built and run on the real stack** |
| P-06 | Aggregation and `gold_backfill` rules | **H** | Replay from the lake through the idempotent writer (D39, D41) | Design | **Built** |
| P-07 | Airflow DAGs and Great Expectations suites | **H** | Reference load, DQ validation, backfill, metrics (D41) | Build | **Built and run inside Airflow (full run, 6 and 7 Dec 2026)** |
| P-08 | Uptime KPI (health check every 10 s, 99% over 2 h) | **H** | Monitor service writing `ops.health_check`; Grafana bar gauge (D44) | Build | **Built; measure in the 2-hour soak** |
| P-09 | Error-log retention | M | Newest 50 files or 30 days | Small build | **Done in v7.5** (D35) |
| P-10 | Consumer lag KPI measurement | **H** | Monitor service reads the committed checkpoint and Kafka offsets (D43) | Build | **Built; checked in the full run (6 and 7 Dec 2026)** |
| P-11 | Site names and regions (placeholders) | L | Replace with real names if the team defines any | Team | Open (low): placeholders `Site 01` to `Site 05`, region `Demo` |
| P-12 | Baseline section 13 KPI table | M | Paste the Planning table word for word | Document | Done: Baseline v1.1 (6 Dec 2026) |
| P-13 | Approval of D21, D22, D28 and the D05 wording | L | One short meeting; record the date and the role (D38) | Team | Closed: no team approval is needed (6 Dec 2026) |

## 5. Legacy numbering

| Old label | Where it appeared | Now |
|---|---|---|
| D-03 event_id, D-04 site_id, D-05 timestamps, D-06 ranges, D-07 unknown types and DLQ | Contract schema text, System Analysis | D06, D07, D08, D09, D10 |
| D-12 to D-27 | Earlier review notes (this project) | D21, D22, D19, D17, D22, D23, D18, D24, D27, D30, D20, D34, D35 and the open points above |
| Requirements section 6 (unnumbered, 8 rows) | Requirements document | Same content as D05 to D15; no new IDs |

The old labels clashed with D12 to D15 and with each other. Do not use them again.

## 6. Baseline v1.1 change list (applied 6 Dec 2026)

1. Section 4: add D16 to D37.
2. Section 8 (event contract): `device_id` and `site_id` at most 20 characters; unit values per section 10.1.
3. Section 9: replace the reason-code table and the order of checks (D21).
4. Section 10.1: temperature unit `°C`. Section 10.2: sites `S01` to `S05` and devices named by site, type letter and number (`S01T01` to `S05P25`); the seed files `data/reference/*.csv` are the source of truth and `sensor_types.csv` gains a `code` column.
5. Section 11: root `LAKE_ROOT`; layers `raw`, `clean`, `late`, `dlq`; partitions; `dlq` columns; `_checkpoints`.
6. Section 12: `fact_sensor_reading.served_ts`; replace `agg_sensor_5min` with the two 1-minute tables; `ops.dlq_event.reason_message` and unique key `(kafka_partition, kafka_offset)`.
7. Section 13: paste the Planning KPI table.
8. Section 14: rename `stream_aggregate_5min` to `stream_aggregate_1min`; add the serving writers, the DLQ persister and the metrics job.
9. Section 16: close items 1 to 3 and 5; list P-01 to P-13.
