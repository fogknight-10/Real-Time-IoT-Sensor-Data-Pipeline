"""Cross-file checks for individual decisions (D17 to D20, D23, D24, D30, D31, D33).

Each test says which decision it protects. If one fails, two places that should agree no longer do.
"""
import re
from pathlib import Path

import yaml

from src.common.errors import duration_seconds
from src.common.reference import default_reference
from src.simulator.simulator import Manifest, parse_args

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = default_reference()


def text(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


COMPOSE = yaml.safe_load(text("docker-compose.yml"))
README = text("README.md")
LOG = text("docs/decisions/decision_log.md")
ENV = text(".env.example")
DOCS = {p: text(p) for p in ("README.md", "docs/decisions/decision_log.md", "docs/RELEASE_NOTES.md",
                             "docs/design/01_context_and_data_flow.md", "docs/design/02_er_diagram.md",
                             "docs/design/06_dashboard_wireframes.md")}


# ---- D17, D18, D19: device and site names
def test_d19_no_document_still_uses_a_retired_id_format():
    stale = re.compile(r"\bdev-\d{4}\b|\bsite-\d{2}\b|\bDEV-\d{4}\b|\bSITE-\d{3}\b")
    allowed = {"docs/decisions/decision_log.md", "docs/RELEASE_NOTES.md"}   # these quote the old formats on purpose
    offenders = [p for p, t in DOCS.items() if p not in allowed and stale.search(t)]
    assert offenders == [], offenders


def test_d18_d19_the_split_and_the_names_agree_everywhere():
    devices = REFERENCE.active_devices()
    per_site_type = {}
    for d in devices.values():
        per_site_type.setdefault((d.site_id, d.sensor_type), []).append(d.device_id)
    assert len(per_site_type) == 20 and all(len(v) == 25 for v in per_site_type.values())
    for (site, sensor), ids in per_site_type.items():
        code = REFERENCE.sensor_types[sensor].code
        assert sorted(ids) == [f"{site}{code}{n:02d}" for n in range(1, 26)]
    assert {t.code for t in REFERENCE.sensor_types.values()} == {"T", "H", "C", "P"}
    assert "S01T01" in README and "S05P25" in README


# ---- D20: units
def test_d20_the_degree_sign_is_in_the_data_and_the_docs_not_in_code():
    assert REFERENCE.sensor_types["temperature"].unit == "\u00b0C"
    assert "\u00b0C" in README and "\u00b0C" in LOG
    for rel in ("README.md", "docs/decisions/decision_log.md"):
        assert not re.search(r"temperature[^\n|]{0,30}-40 to 85 C\b", text(rel)), rel


# ---- D23: de-duplication
def test_d23_deduplication_is_within_the_watermark_everywhere():
    code = text("src/streaming/deduplication.py")
    assert ".dropDuplicatesWithinWatermark(" in code
    assert not re.search(r"\.dropDuplicates\(\[", code.replace("dropDuplicates([\"event_id\"]) would", ""))
    assert "within the watermark" in LOG.lower() and "watermark" in text("docs/design/04_activity_event_processing.md")


# ---- D24: lake
def test_d24_lake_root_layers_and_partitions_agree():
    pipeline = text("src/streaming/pipeline.py")
    assert COMPOSE["x-pipeline-env"]["LAKE_ROOT"].endswith("/workspaces/capstone/data/lake}")
    assert 'ROOT / "data" / "lake"' in pipeline and 'ROOT / "data" / "lake"' in text("scripts/reconcile_run.py")
    for partition in ("ingest_date", "event_date", "received_date"):
        assert partition in pipeline and partition in README and partition in text("docs/design/02_er_diagram.md")
    for layer in ("raw", "clean", "late", "dlq"):
        assert f"`{layer}`" in README


# ---- D30, D31: SQL names and counters
def test_d30_table_names_agree_between_the_documents():
    for name in ("dw.agg_sensor_1min_site", "dw.agg_sensor_1min_device", "ops.dlq_event", "ops.pipeline_metric"):
        assert name in LOG, name
    er = text("docs/design/02_er_diagram.md")
    for entity in ("AGG_SENSOR_1MIN_SITE", "AGG_SENSOR_1MIN_DEVICE", "DLQ_EVENT", "PIPELINE_METRIC"):
        assert entity in er, entity
    for place in (".env.example", "docker-compose.yml", "grafana/provisioning/datasources/sqlserver.yml"):
        assert "iot_capstone" in text(place) or "MSSQL_DATABASE" in text(place), place


def test_d31_counter_names_are_the_same_in_the_metric_table_the_manifest_and_the_log():
    er = text("docs/design/02_er_diagram.md")
    for name in ("extra_fields_dropped", "duplicates_dropped", "late_events"):
        assert name in er and name in LOG, name
    manifest_keys = set(Manifest().expected())
    assert {"late_events", "duplicates_dropped"} <= manifest_keys and "duplicates_suppressed" not in manifest_keys


# ---- D33: fault injection
def test_d33_fault_defaults_are_the_same_in_the_simulator_env_compose_readme_and_log(monkeypatch):
    for name in ("SIM_PCT_LATE", "SIM_PCT_DUPLICATE", "SIM_PCT_MALFORMED", "SIM_PCT_OUT_OF_RANGE", "SIM_LATE_DELAY_SECONDS",
                 "EVENT_WATERMARK", "SIM_EVENTS_PER_SECOND"):
        monkeypatch.delenv(name, raising=False)
    args = parse_args([])
    defaults = tuple(int(v) for v in (args.late_pct, args.duplicate_pct, args.malformed_pct, args.out_of_range_pct))
    assert defaults == (2, 1, 1, 1)
    for name, value in zip(("SIM_PCT_LATE", "SIM_PCT_DUPLICATE", "SIM_PCT_MALFORMED", "SIM_PCT_OUT_OF_RANGE"), defaults):
        assert f"{name}={value}" in ENV
        assert COMPOSE["x-pipeline-env"][name] == "${%s:-%d}" % (name, value)
    assert "2% late, 1% duplicate, 1% malformed and 1% out of range" in README
    assert "2/1/1/1" in LOG


def test_d33_the_late_delay_is_longer_than_the_watermark_in_every_default():
    watermark = duration_seconds(COMPOSE["x-pipeline-env"]["EVENT_WATERMARK"].split(":-")[1].rstrip("}"))
    assert int(COMPOSE["x-pipeline-env"]["SIM_LATE_DELAY_SECONDS"].split(":-")[1].rstrip("}")) > watermark
    assert "SIM_LATE_DELAY_SECONDS=180" in ENV and watermark == 120


# ---- D45, D46, D47
def test_d45_extra_field_setting_is_in_env_compose_and_readme_and_defaults_to_zero(monkeypatch):
    monkeypatch.delenv("SIM_PCT_EXTRA_FIELD", raising=False)
    assert parse_args([]).extra_field_pct == 0
    assert "SIM_PCT_EXTRA_FIELD=0" in ENV
    assert COMPOSE["x-pipeline-env"]["SIM_PCT_EXTRA_FIELD"] == "${SIM_PCT_EXTRA_FIELD:-0}"
    assert "`--extra-field-pct`" in README and "SIM_PCT_EXTRA_FIELD" in README
    assert "### D45 Extra-field injection" in LOG


def test_d46_the_decision_log_title_has_no_version_and_the_version_is_in_the_status_line():
    first, third = LOG.splitlines()[0], LOG.splitlines()[2]
    assert first == "# Decision Log"
    assert "container v8.6" in third
    for path in ("README.md", "docs/design/README.md"):
        heading = (ROOT / path).read_text(encoding="utf-8").splitlines()[0]
        assert not re.search(r"\bv\d+(\.\d+)*\b", heading), (path, heading)


def test_d47_no_decision_waits_for_team_approval_and_the_open_points_are_closed():
    assert "Needs team approval" not in LOG and "needs team approval" not in LOG
    assert "| P-13 |" in LOG and "Closed: no team approval is needed (6 Dec 2026)" in LOG
    assert "Done: Baseline v1.1 (6 Dec 2026)" in LOG
    for number in ("D45", "D46", "D47", "D48", "D49"):
        assert len(re.findall(rf"^### {number} ", LOG, flags=re.M)) == 1, number


def test_the_dashboard_text_names_the_default_injected_share():
    dashboard = (ROOT / "grafana" / "dashboards" / "iot_pipeline.json").read_text(encoding="utf-8")
    assert "about 2% by default (malformed + out of range)" in dashboard and "injected 3%" not in dashboard


def test_d50_automation_is_documented_in_the_log_the_readme_the_procedure_and_the_release_notes():
    assert "### D50 Automated runs and recorded results" in LOG
    for dag in ("iot_full_run", "iot_batch_cycle"):
        assert dag in README, dag
    procedure = (ROOT / "docs/testing/RUN_PROCEDURE.md").read_text(encoding="utf-8")
    for name in ("scripts/full_run.py", "scripts/run_batch_job.py", "ops.batch_job_run", "iot_full_run", "iot_batch_cycle"):
        assert name in procedure, name
    assert "D50" in (ROOT / "docs/RELEASE_NOTES.md").read_text(encoding="utf-8")
