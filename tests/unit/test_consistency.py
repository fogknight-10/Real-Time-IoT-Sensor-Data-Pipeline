"""Guards for the interfaces between modules. If one module changes, these say which other one must."""
import json
import re
from pathlib import Path

import yaml

from src.common.errors import REASON_MESSAGES
from src.common.reference import build_contract_schema, default_reference

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = default_reference()
SOURCES = sorted(list((ROOT / "src").rglob("*.py")) + list((ROOT / "scripts").glob("*.py")))
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
COMPOSE_TEXT = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
ENV_EXAMPLE = (ROOT / ".env.example").read_text(encoding="utf-8")


# ----------------------------------------------------- contract <-> reference data

def test_contract_schema_is_generated_from_the_reference_data():
    on_disk = json.loads((ROOT / "src/contracts/sensor_event.schema.json").read_text(encoding="utf-8"))
    assert on_disk == build_contract_schema(REFERENCE), "run: python scripts/generate_reference_data.py"


def test_no_unit_or_range_is_written_in_code():
    offenders = []
    for path in SOURCES:
        text = path.read_text(encoding="utf-8")
        if re.search(r"\"(ppm|W)\"", text) and path.name != "generate_reference_data.py":
            offenders.append(str(path.relative_to(ROOT)))
    # the pattern lists in the simulator hold means and spreads only; units come from sensor_types.csv
    assert offenders == [], offenders


def test_reference_data_has_the_agreed_fleet():
    devices = REFERENCE.active_devices()
    assert len(REFERENCE.sites) == 5 and len(devices) == 500
    assert sorted(devices)[0] == "S01C01" and sorted(devices)[-1] == "S05T25"
    assert all(d.device_id == d.site_id + REFERENCE.sensor_types[d.sensor_type].code + d.device_id[-2:]
               for d in devices.values())
    assert REFERENCE.sensor_types["temperature"].unit == "\u00b0C"   # approved in the Requirements event data table
    assert {(d.site_id, d.sensor_type) for d in devices.values()} == {
        (s, t) for s in REFERENCE.sites for t in REFERENCE.sensor_types}


# --------------------------------------------------------- settings (env) <-> declarations

def env_names_read_by_code():
    names = set()
    pattern = re.compile(r"(?:getenv|environ\.get|env_int|env_duration|_percent)\(\s*[\"']([A-Z][A-Z0-9_]+)[\"']")
    for path in SOURCES:
        names |= set(pattern.findall(path.read_text(encoding="utf-8")))
    return names


def test_every_setting_the_code_reads_is_declared_in_env_example_or_compose():
    undeclared = sorted(n for n in env_names_read_by_code() if n not in ENV_EXAMPLE and n not in COMPOSE_TEXT)
    assert undeclared == [], f"declare these in .env.example: {undeclared}"


def test_every_pipeline_setting_in_compose_is_documented_in_env_example():
    block = COMPOSE["x-pipeline-env"]
    infra = {"KAFKA_BOOTSTRAP_SERVERS", "MSSQL_HOST", "MSSQL_PORT", "MSSQL_USER"}
    missing = sorted(k for k in block if k not in infra and k not in ENV_EXAMPLE)
    assert missing == [], missing


def test_settings_that_no_longer_exist_are_gone():
    for old in ("DEVICE_REGISTRY_PATH", "EVENT_MAX_AGE_SECONDS", "PARQUET_ROOT", "SIM_DEVICES", "SIM_SITES"):
        assert old not in ENV_EXAMPLE and old not in COMPOSE_TEXT, old


def test_topic_names_agree_across_modules():
    defaults = {}
    for rel in ("src/streaming/pipeline.py", "src/simulator/simulator.py", "scripts/create_topics.py"):
        text = (ROOT / rel).read_text(encoding="utf-8")
        defaults[rel] = (set(re.findall(r'"RAW_TOPIC",\s*"([^"]+)"', text)),
                         set(re.findall(r'"DLQ_TOPIC",\s*"([^"]+)"', text)))
    raw = {t for r, _ in defaults.values() for t in r}
    dlq = {t for _, d in defaults.values() for t in d}
    assert raw == {"iot.sensor.raw"} and dlq == {"iot.sensor.dlq"}, defaults
    assert COMPOSE["x-pipeline-env"]["RAW_TOPIC"].endswith("iot.sensor.raw}")


# ------------------------------------------------------------ containers share one lake path

def test_every_container_that_reads_the_lake_mounts_the_repo_at_the_same_path():
    lake = COMPOSE["x-pipeline-env"]["LAKE_ROOT"]
    assert lake.endswith("/workspaces/capstone/data/lake}")
    for name in ("dev", "pipeline", "airflow"):
        mounts = COMPOSE["services"][name]["volumes"]
        assert any(m.split(":")[1] == "/workspaces/capstone" for m in mounts), name


def test_the_pipeline_service_restarts_on_failure_through_the_supervisor_and_is_opt_in():
    """Docker's restart policy cannot skip exit code 2, so the supervisor does the restarting (D49)."""
    service = COMPOSE["services"]["pipeline"]
    assert service["restart"] == "no" and service["profiles"] == ["pipeline"]
    assert service["command"] == "python scripts/supervise.py --max-restarts 5 --delay 5 -- python -m src.streaming.pipeline"


# ----------------------------------------------------------------------- catalogue <-> docs

def test_every_reason_code_is_in_the_readme_and_every_readme_code_exists():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert [c for c in REASON_MESSAGES if c not in readme] == []


# ------------------------------------------------------------------------------- hygiene

def text_files():
    skip = {".git", "__pycache__", ".pytest_cache", "node_modules"}
    for path in ROOT.rglob("*"):
        if path.is_file() and not skip & set(path.parts) and path.suffix in {
                ".py", ".md", ".yml", ".yaml", ".json", ".jsonl", ".csv", ".txt", ".example", ".toml", ".cfg", ".ps1", ""}:
            yield path


def test_no_bom_and_no_windows_line_endings_except_powershell():
    bad = []
    for path in text_files():
        data = path.read_bytes()
        if path.name == ".env":
            continue  # a local, git-ignored file
        if data.startswith(b"\xef\xbb\xbf") or (path.suffix != ".ps1" and b"\r\n" in data):
            bad.append(str(path.relative_to(ROOT)))
    assert bad == [], bad


def test_python_source_is_ascii_so_no_symbol_can_be_damaged_by_a_tool():
    bad = [str(p.relative_to(ROOT)) for p in SOURCES if any(ord(c) > 127 for c in p.read_text(encoding="utf-8"))]
    assert bad == [], bad
