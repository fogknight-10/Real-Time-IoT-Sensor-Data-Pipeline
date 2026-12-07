"""Error policy: friendly messages, exit codes, and the saved details for unexpected errors."""
import io
import json
import re
import signal
from pathlib import Path

import pytest

from src.common import errors
from src.common.errors import (
    CATALOGUE, ConfigError, DependencyError, classify_exception, env_duration, env_int, run_cli,
)
from src.common.kafka_check import check_kafka

ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------- settings

def test_env_int_uses_default_when_unset_or_blank(monkeypatch):
    monkeypatch.delenv("X_SETTING", raising=False)
    assert env_int("X_SETTING", 120) == 120
    monkeypatch.setenv("X_SETTING", "  ")
    assert env_int("X_SETTING", 120) == 120


@pytest.mark.parametrize("raw", ["abc", "1.5", "0", "-3"])
def test_env_int_rejects_bad_values_with_a_plain_message(monkeypatch, raw):
    monkeypatch.setenv("X_SETTING", raw)
    with pytest.raises(ConfigError) as caught:
        env_int("X_SETTING", 120)
    assert caught.value.code == "E-CFG-001"
    assert "X_SETTING" in caught.value.message and caught.value.hint


@pytest.mark.parametrize("raw", ["2 minutez", "minutes", "-2 minutes", "2"])
def test_env_duration_rejects_bad_values(monkeypatch, raw):
    monkeypatch.setenv("X_WATERMARK", raw)
    with pytest.raises(ConfigError):
        env_duration("X_WATERMARK", "2 minutes")


def test_env_duration_accepts_spark_durations(monkeypatch):
    monkeypatch.setenv("X_WATERMARK", "30 seconds")
    assert env_duration("X_WATERMARK", "2 minutes") == "30 seconds"


# ------------------------------------------------------ recognising failures

def _named(name, module="builtins"):
    cls = type(name, (Exception,), {})
    cls.__module__ = module
    return cls


class _KafkaErr:
    def __init__(self, name): self._name = name
    def name(self): return self._name
    def str(self): return f"fake {self._name}"


@pytest.mark.parametrize("kafka_code,expected", [
    ("_TRANSPORT", "E-DEP-001"), ("_ALL_BROKERS_DOWN", "E-DEP-001"), ("_TIMED_OUT", "E-DEP-001"),
    ("UNKNOWN_TOPIC_OR_PART", "E-DEP-002"), ("TOPIC_AUTHORIZATION_FAILED", "E-DEP-004"),
])
def test_kafka_exceptions_are_classified(kafka_code, expected):
    exc = _named("KafkaException")(_KafkaErr(kafka_code))
    assert classify_exception(exc, bootstrap="kafka:9092").code == expected


@pytest.mark.parametrize("cls,text,expected", [
    ("AnalysisException", "Failed to find data source: kafka. Please deploy", "E-DEP-003"),
    ("StreamingQueryException", "org.apache.kafka.common.errors.TimeoutException: Timed out waiting for a node assignment", "E-DEP-001"),
    ("StreamingQueryException", "Failed to construct kafka consumer", "E-DEP-001"),
    ("StreamingQueryException", "UnknownTopicOrPartitionException: topic x", "E-DEP-002"),
    ("StreamingQueryException", "java.io.IOException: Permission denied", "E-CFG-004"),
    ("StreamingQueryException", "Partition iot.sensor.raw-0's offset was changed from 90 to 10", "E-RUN-002"),
    ("ParseException", "Syntax error at or near 'minutez'", "E-CFG-001"),
])
def test_spark_exceptions_are_classified(cls, text, expected):
    assert classify_exception(_named(cls)(text)).code == expected


def test_unknown_streaming_failure_is_left_for_the_team_to_study():
    assert classify_exception(_named("StreamingQueryException")("some new failure")) is None


def test_sql_server_login_failure_is_explained():
    exc = _named("Error", module="pyodbc")("('28000', \"Login failed for user 'sa'\")")
    err = classify_exception(exc)
    assert err.code == "E-DEP-006" and "MSSQL_SA_PASSWORD" in err.hint


def test_plain_os_errors_are_classified():
    assert classify_exception(FileNotFoundError(2, "No such file", "/x.json")).code == "E-CFG-002"
    assert classify_exception(PermissionError(13, "denied", "/x")).code == "E-CFG-004"
    assert classify_exception(json.JSONDecodeError("bad", "{", 1)).code == "E-CFG-003"
    assert classify_exception(ZeroDivisionError()) is None


# ------------------------------------------------------------------ run_cli

def test_run_cli_prints_code_message_and_hint_for_known_errors():
    def main():
        raise DependencyError("E-DEP-001", "Cannot reach Kafka at kafka:9092.", "Start Kafka.")
    out = io.StringIO()
    assert run_cli(main, "simulator", stream=out) == 3
    text = out.getvalue()
    assert "ERROR [E-DEP-001] Cannot reach Kafka at kafka:9092." in text
    assert "What to do: Start Kafka." in text and "Traceback" not in text


def test_run_cli_config_errors_exit_with_code_2():
    def main():
        raise ConfigError("E-CFG-001", "bad setting")
    assert run_cli(main, "job", stream=io.StringIO()) == 2


def test_run_cli_unexpected_error_is_short_on_screen_and_complete_in_a_log(tmp_path, monkeypatch):
    monkeypatch.setenv("ERROR_LOG_DIR", str(tmp_path))
    monkeypatch.setenv("RAW_TOPIC", "iot.sensor.raw")

    def main():
        raise RuntimeError("something nobody planned for")
    out = io.StringIO()
    assert run_cli(main, "streaming pipeline", stream=out) == 1
    text = out.getvalue()
    assert "E-UNX-000" in text and "Traceback" not in text and "RuntimeError" not in text
    reference = re.search(r"Reference: (\S+)", text).group(1)
    logs = list(tmp_path.glob(f"streaming-pipeline-{reference}.log"))
    assert len(logs) == 1
    details = logs[0].read_text(encoding="utf-8")
    assert "RuntimeError: something nobody planned for" in details
    assert "RAW_TOPIC=iot.sensor.raw" in details
    assert "PASSWORD" not in details.upper()


def test_run_cli_third_party_failures_are_friendly_and_keep_details(tmp_path, monkeypatch):
    monkeypatch.setenv("ERROR_LOG_DIR", str(tmp_path))

    def main():
        raise _named("AnalysisException")("Failed to find data source: kafka.")
    out = io.StringIO()
    assert run_cli(main, "streaming pipeline", stream=out) == 3
    assert "E-DEP-003" in out.getvalue() and len(list(tmp_path.glob("*.log"))) == 1


def test_run_cli_survives_an_unwritable_log_folder(monkeypatch, tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    monkeypatch.setenv("ERROR_LOG_DIR", str(blocker / "sub"))   # cannot be created
    out = io.StringIO()
    assert run_cli(lambda: 1 / 0, "job", stream=out) == 1
    assert "E-UNX-000" in out.getvalue()


def test_run_cli_ctrl_c_is_a_quiet_stop():
    def main():
        raise KeyboardInterrupt
    out = io.StringIO()
    assert run_cli(main, "simulator", stream=out) == 130
    assert "stopped by request" in out.getvalue()


def test_run_cli_lets_argparse_exit_through():
    def main():
        raise SystemExit(2)
    with pytest.raises(SystemExit):
        run_cli(main, "simulator", stream=io.StringIO())


def test_run_cli_passes_through_a_return_code():
    assert run_cli(lambda: 7, "job") == 7
    assert run_cli(lambda: None, "job") == 0


# ---------------------------------------------------------- Kafka pre-check

def test_check_kafka_reports_an_unreachable_broker():
    with pytest.raises(DependencyError) as caught:
        check_kafka("localhost:9", ["iot.sensor.raw"], timeout=1.5)
    assert caught.value.code == "E-DEP-001" and "localhost:9" in caught.value.message


# --------------------------------------------------------- the catalogue

def test_every_code_used_in_the_project_is_in_the_catalogue():
    used = set()
    for folder in ("src", "scripts"):
        for path in (ROOT / folder).rglob("*.py"):
            used |= set(re.findall(r'"(E-[A-Z]{3}-\d{3})"', path.read_text(encoding="utf-8")))
    assert used, "no error codes found; the scan is broken"
    assert used <= set(CATALOGUE), f"codes missing from CATALOGUE: {sorted(used - set(CATALOGUE))}"


def test_every_catalogue_code_is_documented_in_the_readme():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    missing = [code for code in CATALOGUE if code not in readme]
    assert not missing, f"document these error codes in README.md: {missing}"


def test_every_reason_code_has_a_plain_message():
    from src.common.errors import REASON_MESSAGES
    for code, message in REASON_MESSAGES.items():
        assert message and message.endswith("."), code


# ------------------------------------------------------------- log retention

def _age(path, seconds):
    import os
    import time as _time
    stamp = _time.time() - seconds
    os.utime(path, (stamp, stamp))


def test_pruning_keeps_the_newest_fifty_and_drops_older_files_beyond_them(tmp_path):
    for i in range(60):                       # 60 files, 40 days old; old-00 is the newest of them
        path = tmp_path / f"old-{i:02d}.log"
        path.write_text("x")
        _age(path, 40 * 86400 + i * 60)
    for i in range(5):                        # 5 files from the last hour
        path = tmp_path / f"recent-{i}.log"
        path.write_text("x")
        _age(path, 3600)
    errors.save_error_details(RuntimeError("boom"), "job", log_dir=tmp_path)    # writes the 66th file
    names = {p.name for p in tmp_path.glob("*.log")}
    # newest 50 = the new file + 5 recent + old-00 .. old-43; old-44 .. old-59 are older than 30 days and beyond 50
    assert len(names) == 50
    assert {f"recent-{i}.log" for i in range(5)} <= names
    assert {f"old-{i:02d}.log" for i in range(44)} <= names
    assert not {f"old-{i:02d}.log" for i in range(44, 60)} & names


def test_files_beyond_fifty_are_kept_while_they_are_younger_than_thirty_days(tmp_path):
    for i in range(60):
        path = tmp_path / f"day-{i:02d}.log"
        path.write_text("x")
        _age(path, 5 * 86400 + i * 60)        # all about 5 days old
    errors.save_error_details(RuntimeError("boom"), "job", log_dir=tmp_path)
    assert len(list(tmp_path.glob("*.log"))) == 61                              # nothing is old enough to delete
