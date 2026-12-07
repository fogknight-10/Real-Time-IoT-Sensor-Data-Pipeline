"""Run one batch job and record its result (decision D50).

    scripts/run_batch_job.py --job gold_backfill --run-id <airflow run id> -- gold_backfill.py --from ... --to ...

The job's exit code is passed on, so Airflow still shows the task as failed when the job failed. The record goes to
a JSON file, to a day summary in Markdown and (when SQL Server answers) to ops.batch_job_run. A problem while recording
is a warning: it must never turn a good job into a failed one.
"""
import logging
import re
from pathlib import Path

from src.orchestration.records import (
    FAIL, OK, SUMMARY_MAX, StepRecord, parse_stamp, run_command, safe_name, stamp, tail, utc_now, write_json,
)

log = logging.getLogger(__name__)

INSERT_BATCH = ("INSERT INTO ops.batch_job_run (job_name, run_id, started_at, ended_at, duration_seconds, status, exit_code, summary) "
                "VALUES (?, ?, CAST(? AS DATETIME2(3)), CAST(? AS DATETIME2(3)), ?, ?, ?, ?)")


# Lines that are not the job's outcome: the Spark console progress bar ("[Stage 3:>  (16 + 16) / 200]", switched off by
# spark_settings) and Spark or Python warnings. The job's own lines (plain prints or INFO log lines) are what remains.
PROGRESS_BAR = re.compile(r"^\[Stage \d+:")
NOT_OUTCOME = re.compile(r"(^|\s)(WARN|WARNING|DEBUG|TRACE)(\s|:)|^Setting default log level|^To adjust logging level|^Using Spark's default log4j|Warning:")


def summarize(output, code):
    """The last meaningful line of the job's output (or the error line when it failed)."""
    lines = [line.strip() for line in output.splitlines()
             if line.strip() and not PROGRESS_BAR.match(line.strip()) and not NOT_OUTCOME.search(line.strip())]
    if not lines:
        anything = [line.strip() for line in output.splitlines() if line.strip() and not PROGRESS_BAR.match(line.strip())]
        if code != 0 and anything:
            return anything[-1][:SUMMARY_MAX]
        return "no output" if code == 0 else f"exit code {code}, no output"
    errors = [line for line in lines if line.startswith("ERROR")]
    return (errors[0] if code != 0 and errors else lines[-1])[:SUMMARY_MAX]


def run_job(job, argv, *, run_id="", report_root, cwd=None, timeout=None, connect_fn=None, clock=utc_now):
    """Run argv, write the record, return (record, exit_code)."""
    started = clock()
    code, output = run_command(argv, cwd=cwd, timeout=timeout)
    ended = clock()
    record = StepRecord(
        name=job, title=job, status=OK if code == 0 else FAIL, started_at=stamp(started), ended_at=stamp(ended),
        seconds=round((ended - started).total_seconds(), 2), summary=summarize(output, code),
        details={"run_id": run_id, "exit_code": code, "command": " ".join(argv[1:])}, output_tail=tail(output),
    )
    _store_file(record, report_root, run_id)
    _store_sql(record, run_id, connect_fn)
    return record, code


def _store_file(record, report_root, run_id):
    try:
        day = record.started_at[:10]
        name = f"{record.started_at[11:19].replace(':', '')}-{record.name}.json"
        folder = Path(report_root) / "batch" / day
        write_json(folder / name, {**record.to_dict(), "run_id": run_id})
        write_day_summary(folder)
    except OSError as exc:
        log.warning("Could not write the job record: %s", exc)


def _store_sql(record, run_id, connect_fn):
    if connect_fn is None:
        return
    try:
        conn = connect_fn()
        try:
            conn.cursor().execute(INSERT_BATCH, record.name, run_id or None, record.started_at, record.ended_at,
                                  record.seconds, record.status, record.details["exit_code"], record.summary)
            conn.commit()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001 - recording must not fail the job
        log.warning("Could not write the job record to ops.batch_job_run: %s", type(exc).__name__)


def load_records(folder):
    import json
    records = []
    for path in sorted(Path(folder).glob("*.json")):
        try:
            records.append(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, ValueError):
            continue
    return records


def render_day_summary(day, records):
    lines = [f"# Batch job results, {day}", "",
             "| Started (UTC) | Job | Result | Seconds | Airflow run | Outcome |", "|---|---|---|---|---|---|"]
    for r in sorted(records, key=lambda r: r["started_at"]):
        lines.append(f"| {r['started_at'][11:19]} | {r['name']} | {'passed' if r['status'] == OK else 'FAILED'} | "
                     f"{r['seconds']} | {r.get('run_id') or '-'} | {r['summary'].replace('|', '/')} |")
    failed = sum(1 for r in records if r["status"] != OK)
    lines += ["", f"{len(records)} runs, {failed} failed."]
    return "\n".join(lines) + "\n"


def write_day_summary(folder):
    folder = Path(folder)
    records = load_records(folder)
    (folder / "summary.md").write_text(render_day_summary(folder.name, records), encoding="utf-8", newline="\n")


def render_cycle_report(run_id, records):
    """The report for one Airflow run of iot_batch_cycle: every job of that run, in order."""
    mine = sorted((r for r in records if r.get("run_id") == run_id), key=lambda r: r["started_at"])
    ok = all(r["status"] == OK for r in mine) and bool(mine)
    lines = [f"# Batch cycle report, run {run_id}", "",
             f"Result: **{'all jobs passed' if ok else 'at least one job failed or no job ran'}**.", "",
             "| Order | Job | Result | Started (UTC) | Seconds | Outcome |", "|---|---|---|---|---|---|"]
    for i, r in enumerate(mine, 1):
        lines.append(f"| {i} | {r['name']} | {'passed' if r['status'] == OK else 'FAILED'} | {r['started_at'][11:19]} | "
                     f"{r['seconds']} | {r['summary'].replace('|', '/')} |")
    for r in mine:
        if r["status"] != OK and r.get("output_tail"):
            lines += ["", f"Last output of {r['name']}:", "", "```", *r["output_tail"][-10:], "```"]
    return "\n".join(lines) + "\n", ok


def write_cycle_report(run_id, report_root):
    """Collect today's and yesterday's records for the run id (a cycle can cross midnight UTC) and write the report."""
    from datetime import timedelta
    today = utc_now().date()
    records = []
    for day in (today - timedelta(days=1), today):
        records += load_records(Path(report_root) / "batch" / day.isoformat())
    text, ok = render_cycle_report(run_id, records)
    path = Path(report_root) / "batch" / "cycles" / f"{safe_name(run_id)}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")
    return path, ok
