# Automated runs and how their results are recorded

Two automations exist (decision D50). Both write their results to files that are committed with the project, so the
team can show them at the capstone discussion.

## 1. The full run (5 minutes by default)

What it is: one command, or one Airflow DAG, that does what the team does by hand in D42 and writes a report.

| Stage | What happens | Component |
|---|---|---|
| 1 | Devices send readings | Simulator: 500 devices, 5 sites, 4 sensor types, 500 events/s, 2% late, 1% duplicate, 1% malformed, 1% out of range, 1% extra field |
| 2 | Kafka keeps every message | `iot.sensor.raw`, dead letters in `iot.sensor.dlq` |
| 3 | Spark validates, checks lateness, removes duplicates | Structured Streaming into `raw`, `clean`, `late`, `dlq` |
| 4 | Valid events reach SQL Server | One transaction per micro-batch, idempotent |
| 5 | The monitor measures lag and uptime | `ops.pipeline_metric`, `ops.health_check` |
| 6 | Batch jobs repair and check | `gold_backfill`, `compute_metrics`, `run_dq` |
| 7 | Grafana shows the result | Dashboard |

Before the run, start the services (Airflow cannot control Docker, so this is the one manual step):

    docker compose up -d
    docker compose --profile pipeline up -d pipeline monitor

Run it from the dev container:

    python scripts/full_run.py                 # 300 s at 500 events/s, 15 s lag grace
    python scripts/full_run.py --duration 60 --rate 100     # a trial

Or in Airflow: open the DAG `iot_full_run`, choose Trigger with config, keep or change the four parameters
(`duration_seconds`, `rate`, `extra_field_pct`, `lag_grace_seconds`) and trigger it. One task per step; the `report` task runs even if a step failed.

Ready check: `preflight` also waits (up to `ready_wait_seconds`, default 120; DAG parameter, `--ready-wait-seconds`, or `FULL_RUN_READY_WAIT_SECONDS`) until the streaming job has committed a batch in the last 10 s, or is caught up with nothing waiting in Kafka. If not, it fails with "the streaming job is still starting, try again in a minute": start the services, wait a minute, run again. While it waits it prints `streaming job catching up: N messages left` every 10 s; on a first start with fresh checkpoints it says `first batch still running (a first start on fresh checkpoints re-reads the whole topic)`. The wait is shown in the report header.

Drain (decision D53): after the simulator stops, `drain` waits until every streaming query has caught up with its topic, meaning its committed offsets equal the topic end offsets on every partition. Stage 1 reads `iot.sensor.raw` (raw, clean, late, reject, serve_facts). Stage 2 reads `iot.sensor.dlq` (dlq, serve_dlq); its end offsets are read only after `reject` has caught up, because reject writes to that topic. One 120 s limit covers both stages. The step reports the time of each path, for example `drain: raw path caught up in 4.2 s; dlq path caught up in 11.8 s (after reject)`. If the limit passes it fails with `E-RUN-003` naming every query still behind and its remaining messages; the reconciliations then do not run on a partial drain.

Steps, in order: `preflight`, `baseline`, `simulate`, `drain`, `reconcile_lake`, `reconcile_sql`, `batch_jobs`, `kpis`, then the report.

Where the result is: `docs/testing/runs/full/<run id>/`

| File | Content |
|---|---|
| `report.md` | The report: result, steps with times, workflow table, what was sent, both reconciliations, batch jobs, KPI table, any problem with its last output lines |
| `report.json` | The same numbers for tools |
| `steps/NN-name.json` | One record per step |
| `state.json` | Start time, counts before the run, manifest name |

How the lag KPI is judged (decision D52): the first batch after a quiet period is slow, so lag readings in the first 15 s after the simulator starts are **not judged**.
The KPI "Consumer lag (highest after the first 15 s)" must stay at or under 5 s. The report shows the startup readings on their own line,
"Consumer lag in the first 15 s (startup, not judged): <value>", and the median lag under the KPI. Change the period with `FULL_RUN_LAG_GRACE_SECONDS`,
`--lag-grace-seconds` or the DAG parameter; 0 judges every reading. Quote both lines when you present the run.

The run passes when every step passed and no measured KPI is missed. A KPI with no data is reported as *not measured*, never as met.

### What to record for the discussion

Keep `report.md` of the run you present. Add under it, in your own words: the container limits (CPU, memory) of the machine,
what surprised you, and anything you changed after the run. If a run fails, keep that report too: the failure and the fix are part of the story
(the first real run found the missing Kafka jar, D49).

## 2. The batch cycle (Airflow, daily)

The DAG `iot_batch_cycle` (02:00 UTC, or on demand) runs the original Airflow scope in order:
`load_reference`, `gold_backfill`, `daily_metrics`, `data_quality`, then `batch_report`.

Every batch job in every batch DAG runs through `scripts/run_batch_job.py`, which passes the exit code on and records:

| Where | Content |
|---|---|
| `docs/testing/runs/batch/<day>/<time>-<job>.json` | One record per run: job, result, seconds, outcome, last output lines, Airflow run id |
| `docs/testing/runs/batch/<day>/summary.md` | Table of all runs of that day |
| `docs/testing/runs/batch/cycles/<run id>.md` | Report of one `iot_batch_cycle` run |
| SQL Server `ops.batch_job_run` | One row per run, for queries and the dashboard |

A problem while recording (SQL down, folder not writable) is a warning. It never turns a good job into a failed one.

## What this has not shown yet

The automation was tested with stand-ins (fake Kafka, fake SQL Server, hand-made lake). It has not been run on the real stack.
The first real run produces the first real report; run the trial (`--duration 60 --rate 100`) before the full 5 minutes.
