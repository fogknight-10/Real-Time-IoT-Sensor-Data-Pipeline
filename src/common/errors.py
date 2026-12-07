"""Project-wide error policy: one catalogue, plain messages, safe exits.

Three kinds of problem, three treatments:

1. Bad data (an event that breaks the contract) is expected. It never stops a
   job. The event goes to the dead-letter queue with a reason code and a plain
   message (REASON_MESSAGES).
2. Operator problems (a wrong setting, a missing file, Kafka not running) are
   expected. The job stops at once with one clear message, what to do about it,
   and an exit code: 2 = configuration, 3 = something it depends on is not
   available.
3. Anything else is a bug or an unforeseen failure. The job prints a short
   message with a reference number and saves the full technical details under
   logs/errors/ so the team can study it. Exit code 1.

Keep message text ASCII-only in this file; write symbols as \\u escapes.
"""

from __future__ import annotations

import errno
import json
import os
import re
import signal
import sys
import tempfile
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

EXIT_UNEXPECTED = 1
EXIT_CONFIG = 2
EXIT_DEPENDENCY = 3
EXIT_INTERRUPTED = 130

# Every operator-facing error code the project can print.
CATALOGUE = {
    "E-CFG-001": "A setting has an invalid value",
    "E-CFG-002": "A required file or folder was not found or cannot be read",
    "E-CFG-003": "A file has invalid content",
    "E-CFG-004": "An output folder cannot be used",
    "E-CFG-005": "A required setting is missing",
    "E-CFG-006": "The Spark Kafka connector in this image is incomplete",
    "E-DEP-001": "Kafka is not reachable",
    "E-DEP-002": "A Kafka topic does not exist",
    "E-DEP-003": "The Spark Kafka connector is not installed",
    "E-DEP-004": "Kafka reported an error",
    "E-DEP-005": "Events were not delivered to Kafka",
    "E-DEP-006": "SQL Server is not reachable or rejected the login",
    "E-RUN-002": "Saved progress does not match Kafka or the current job",
    "E-RUN-003": "The streaming job did not catch up in time (full run, drain step)",
    "E-UNX-000": "Unexpected internal error (details saved to a log file)",
}

# Reason codes used when an event is sent to the dead-letter queue.
REASON_MESSAGES = {
    "INVALID_JSON": "The message is not valid JSON, so it could not be read.",
    "WRONG_TYPE": "The message or one of its fields has the wrong data type "
                  "(an event must be a JSON object and value must be a number).",
    "MISSING_FIELD": "A required field is missing.",
    "NULL_VALUE": "The sensor value is empty (null).",
    "BAD_EVENT_ID": "event_id is not a valid UUID.",
    "UNKNOWN_SENSOR_TYPE": "sensor_type must be temperature, humidity, co2 or power.",
    "BAD_TIMESTAMP": "event_ts is not a valid UTC timestamp "
                     "(expected form: 2026-01-31T12:00:00.000Z).",
    "FUTURE_TIMESTAMP": "event_ts is more than 5 seconds in the future.",
    "UNIT_MISMATCH": "The unit does not match the sensor type "
                     "(temperature \u00b0C, humidity %, co2 ppm, power W).",
    "OUT_OF_RANGE": "The sensor value is outside the allowed range for its sensor type.",
    "UNKNOWN_DEVICE": "device_id is not in the device registry.",
    "SITE_MISMATCH": "site_id does not match the site registered for this device.",
    "SENSOR_TYPE_MISMATCH": "sensor_type does not match the sensor type registered for this device.",
    "SCHEMA_VALIDATION_ERROR": "A field has an invalid format or length.",
    "PROCESSING_ERROR": "The event could not be processed because of an internal "
                        "problem. The technical details were logged.",
}
DEFAULT_REASON_MESSAGE = "The event was rejected."

# Position of each check in the ordered validation (src/data_quality/event_validation.py).
# WRONG_TYPE is checked twice; its first position is listed. PROCESSING_ERROR is not a check.
CHECK_ORDER = {
    "INVALID_JSON": 1, "WRONG_TYPE": 2, "MISSING_FIELD": 3, "NULL_VALUE": 4, "BAD_EVENT_ID": 6,
    "SCHEMA_VALIDATION_ERROR": 7, "BAD_TIMESTAMP": 8, "FUTURE_TIMESTAMP": 9, "UNKNOWN_SENSOR_TYPE": 10,
    "UNKNOWN_DEVICE": 11, "SITE_MISMATCH": 12, "SENSOR_TYPE_MISMATCH": 13, "UNIT_MISMATCH": 14,
    "OUT_OF_RANGE": 15,
}


class ProjectError(Exception):
    """An error with a catalogue code, a plain message and a next step."""

    exit_code = EXIT_UNEXPECTED

    def __init__(self, code, message, hint=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.hint = hint


class ConfigError(ProjectError, ValueError):
    """A setting, file or folder is wrong. The operator can fix it."""

    exit_code = EXIT_CONFIG


class DependencyError(ProjectError):
    """Something the job needs (Kafka, a connector, SQL Server) is unavailable."""

    exit_code = EXIT_DEPENDENCY


# ---------------------------------------------------------------- settings

def env_int(name, default, *, minimum=1):
    """Read a whole-number setting from the environment."""
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw.strip())
    except ValueError:
        value = None
    if value is None or value < minimum:
        raise ConfigError(
            "E-CFG-001",
            f"{name} must be a whole number of {minimum} or more, but it is {raw!r}.",
            f"Set {name} in .env (for example {name}={default}) and start again.",
        )
    return value


def env_bool(name, default):
    """Read a true/false setting (true, false, 1, 0, yes, no)."""
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    value = raw.strip().lower()
    if value in ("1", "true", "yes", "on"):
        return True
    if value in ("0", "false", "no", "off"):
        return False
    raise ConfigError("E-CFG-001", f"{name} must be true or false, but it is {raw!r}.",
                      f"Set {name}=true or {name}=false in .env and start again.")


_DURATION = re.compile(r"^(\d+)\s+(second|minute|hour|day)s?$")
_UNIT_SECONDS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}


def duration_seconds(text):
    """'2 minutes' -> 120. The text must already have passed env_duration()."""
    number, unit = _DURATION.match(text.strip()).groups()
    return int(number) * _UNIT_SECONDS[unit]


def env_duration(name, default):
    """Read a Spark duration such as '2 minutes' from the environment."""
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    if not _DURATION.match(raw.strip()):
        raise ConfigError(
            "E-CFG-001",
            f"{name} must look like '2 minutes' (a number and a unit), but it is {raw!r}.",
            f"Set {name} in .env, for example {name}={default}, and start again.",
        )
    return raw.strip()


# ---------------------------------------------------- recognising failures

_KAFKA_UNREACHABLE = {"_TRANSPORT", "_ALL_BROKERS_DOWN", "_TIMED_OUT", "_RESOLVE", "_TIMED_OUT_QUEUE"}
_KAFKA_NO_TOPIC = {"UNKNOWN_TOPIC_OR_PART", "_UNKNOWN_TOPIC", "_UNKNOWN_PARTITION"}

KAFKA_UNREACHABLE_HINT = (
    "Check that the Kafka container is running (docker compose ps) and that "
    "KAFKA_BOOTSTRAP_SERVERS is correct. Inside the dev container it is kafka:9092."
)
TOPIC_MISSING_HINT = "Create the topics with: python scripts/create_topics.py"


CONNECTOR_REBUILD_HINT = ("Rebuild the images, then start again: docker compose build dev pipeline monitor init, "
                          "docker compose up -d, docker compose --profile pipeline up -d pipeline monitor.")


def connector_incomplete(missing=()):
    """A jar of the Spark Kafka connector is missing. Restarting cannot fix it, so this is a configuration error (exit 2)."""
    names = ", ".join(str(m).replace("/", ".") for m in missing)
    detail = f" (missing: {names})" if names else ""
    return ConfigError("E-CFG-006", f"The Spark Kafka connector in this image is incomplete{detail}.", CONNECTOR_REBUILD_HINT)


def kafka_unreachable(bootstrap=None):
    where = f" at {bootstrap}" if bootstrap else ""
    return DependencyError("E-DEP-001", f"Cannot reach Kafka{where}.", KAFKA_UNREACHABLE_HINT)


def _kafka_code_name(err):
    try:
        return err.name()
    except Exception:  # noqa: BLE001 - not a KafkaError object
        return ""


def classify_exception(exc, *, bootstrap=None):
    """Turn a known third-party failure into a ProjectError, or return None."""
    if isinstance(exc, ProjectError):
        return exc

    name = type(exc).__name__
    module = type(exc).__module__ or ""
    text = str(exc)

    if name == "KafkaException":
        err = exc.args[0] if exc.args else None
        code = _kafka_code_name(err)
        if code in _KAFKA_UNREACHABLE:
            return kafka_unreachable(bootstrap)
        if code in _KAFKA_NO_TOPIC:
            return DependencyError("E-DEP-002", "The Kafka topic does not exist.", TOPIC_MISSING_HINT)
        detail = err.str() if hasattr(err, "str") else text
        return DependencyError(
            "E-DEP-004", f"Kafka reported an error: {detail}",
            "Check the Kafka container logs (docker compose logs kafka).",
        )

    if name == "AnalysisException" and "Failed to find data source: kafka" in text:
        return DependencyError(
            "E-DEP-003", "Spark cannot find its Kafka connector.",
            "Run the job inside the dev container, which has the connector built in, or rebuild the dev image.",
        )

    # A Kafka class is missing from the jars folder: permanent until the image is rebuilt (first real run, v8.1).
    if re.search(r"NoClassDefFoundError|ClassNotFoundException", text) and re.search(r"kafka", text, re.IGNORECASE):
        return connector_incomplete(re.findall(r"org[/.]apache[/.]spark[/.\w$]*[Kk]afka[\w$]*", text)[:1])

    if name == "StreamingQueryException":
        if re.search(r"offset was changed|were deleted|out of range|StateSchemaNotCompatible", text):
            return ConfigError(
                "E-RUN-002",
                "The saved progress (checkpoint) no longer matches Kafka or the job.",
                "This happens after a topic is recreated or the job changed. Stop the job, "
                "delete the folder named in the technical details under LAKE_ROOT/_checkpoints, "
                "and start again. Events published while the job was stopped may be skipped "
                "unless KAFKA_STARTING_OFFSETS=earliest (the default).",
            )
        if re.search(r"Timed out waiting for a node|Failed to construct kafka|Connection to node|"
                     r"Connection refused|NoBrokersAvailable|TimeoutException", text):
            return kafka_unreachable(bootstrap)
        if re.search(r"UnknownTopicOrPartition|[Tt]opic .*(not present|does not exist)", text):
            return DependencyError("E-DEP-002", "The Kafka topic does not exist.", TOPIC_MISSING_HINT)
        if re.search(r"Permission denied|AccessDenied|No space left|Read-only file system", text):
            return ConfigError(
                "E-CFG-004", "The data folder cannot be written to.",
                "Check LAKE_ROOT, its permissions and the free disk space.",
            )
        return None

    if name == "ParseException":
        return ConfigError(
            "E-CFG-001", "A setting contains text that Spark cannot read.",
            "Check EVENT_WATERMARK; it must look like '2 minutes'.",
        )

    if module.startswith("pyodbc"):
        if "Login failed" in text:
            return DependencyError(
                "E-DEP-006", "SQL Server rejected the login.",
                "Check MSSQL_SA_PASSWORD in .env. SQL Server keeps the password it was first "
                "started with; if you changed it later, remove the sqlserver volume and start again.",
            )
        return DependencyError(
            "E-DEP-006", "SQL Server is not reachable.",
            "Check that the sqlserver container is healthy (docker compose ps) and that "
            "MSSQL_HOST and MSSQL_PORT are correct.",
        )

    if isinstance(exc, PermissionError):
        return ConfigError(
            "E-CFG-004", f"Permission denied: {exc.filename or 'a file or folder'}.",
            "Check the folder permissions, or the LAKE_ROOT / ERROR_LOG_DIR settings.",
        )
    if isinstance(exc, OSError) and exc.errno == errno.ENOSPC:
        return ConfigError("E-CFG-004", "The disk is full.", "Free some disk space and start again.")
    if isinstance(exc, FileNotFoundError):
        return ConfigError(
            "E-CFG-002", f"File or folder not found: {exc.filename or 'unknown'}.",
            "Check the path in your settings (.env) and that the file exists.",
        )
    if isinstance(exc, json.JSONDecodeError):
        return ConfigError(
            "E-CFG-003", f"A JSON file is not valid (line {exc.lineno}, column {exc.colno}).",
            "Fix the syntax or restore the file from the repository.",
        )
    return None


# --------------------------------------------------------------- reporting

# Error logs are kept for 30 days; the newest 50 are always kept, whatever their age.
KEEP_NEWEST_LOGS = 50
KEEP_LOG_DAYS = 30


def _prune_logs(folder):
    """Delete old incident files so a restart loop cannot fill the disk."""
    try:
        files = sorted(folder.glob("*.log"), key=lambda p: p.stat().st_mtime, reverse=True)
        cutoff = time.time() - KEEP_LOG_DAYS * 86400
        for path in files[KEEP_NEWEST_LOGS:]:
            if path.stat().st_mtime < cutoff:
                path.unlink()
    except OSError:
        pass  # pruning is housekeeping; never let it hide the real error


_CONTEXT_KEYS = (
    "KAFKA_BOOTSTRAP_SERVERS", "RAW_TOPIC", "DLQ_TOPIC", "LAKE_ROOT", "EVENT_WATERMARK",
    "TRIGGER_FILE_SINK", "TRIGGER_LATENCY_PATH", "KAFKA_STARTING_OFFSETS", "REFERENCE_DIR",
)


def format_error(err):
    lines = [f"ERROR [{err.code}] {err.message}"]
    if err.hint:
        lines.append(f"  What to do: {err.hint}")
    return "\n".join(lines)


def save_error_details(exc, program, *, log_dir=None):
    """Write the full technical details to a log file; return (reference, path)."""
    now = datetime.now(timezone.utc)
    reference = f"{now:%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:4]}"
    slug = re.sub(r"[^a-z0-9]+", "-", program.lower()).strip("-") or "job"
    folder = Path(log_dir or os.getenv("ERROR_LOG_DIR") or ROOT / "logs" / "errors")
    body = [
        f"Reference: {reference}",
        f"Program: {program}",
        f"Time (UTC): {now.isoformat(timespec='seconds')}",
        f"Python: {sys.version.split()[0]}",
        f"Command: {' '.join(sys.argv)}",
        "Settings (non-secret):",
        *[f"  {key}={os.getenv(key)}" for key in _CONTEXT_KEYS if os.getenv(key) is not None],
        "",
        "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)),
    ]
    for candidate in (folder, Path(tempfile.gettempdir()) / "capstone-errors"):
        try:
            candidate.mkdir(parents=True, exist_ok=True)
            path = candidate / f"{slug}-{reference}.log"
            path.write_text("\n".join(body), encoding="utf-8")
            _prune_logs(candidate)
            return reference, path
        except OSError:
            continue
    return reference, None


def _raise_keyboard_interrupt(signum, frame):
    raise KeyboardInterrupt


def run_cli(main, program, *, bootstrap=None, stream=None):
    """Run main() and turn any failure into a plain message and an exit code."""
    stream = stream or sys.stderr
    try:
        signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)
    except (ValueError, OSError):  # not the main thread
        pass
    try:
        result = main()
        return result if isinstance(result, int) else 0
    except SystemExit:
        raise
    except KeyboardInterrupt:
        print(f"{program} stopped by request.", file=stream)
        return EXIT_INTERRUPTED
    except Exception as exc:  # noqa: BLE001 - last line of defence by design
        known = classify_exception(exc, bootstrap=bootstrap)
        if known is not None:
            print(format_error(known), file=stream)
            if known is not exc:  # a third-party failure: keep the details for the team
                reference, path = save_error_details(exc, program)
                if path:
                    print(f"  Technical details (reference {reference}): {path}", file=stream)
            return known.exit_code
        reference, path = save_error_details(exc, program)
        print(f"ERROR [E-UNX-000] The {program} stopped because of an unexpected problem.", file=stream)
        print(f"  Reference: {reference}", file=stream)
        if path:
            print(f"  Technical details were saved to: {path}", file=stream)
        print("  What to do: run it once more. If it happens again, send that log file "
              "to the team and keep the file.", file=stream)
        return EXIT_UNEXPECTED
