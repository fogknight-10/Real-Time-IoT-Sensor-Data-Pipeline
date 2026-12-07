"""Step and job records for the automated runs (decision D50).

A record says what ran, when, how long it took, whether it passed, and the few lines worth keeping.
The same shapes feed the Markdown reports and the SQL table ops.batch_job_run.
"""
import json
import re
import subprocess
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

OK, FAIL, SKIPPED = "ok", "fail", "skipped"
TAIL_LINES = 25
SUMMARY_MAX = 400
_SECRET = re.compile(r"(PWD|PASSWORD|SECRET)\s*=\s*[^;\s]+", re.IGNORECASE)


def utc_now():
    return datetime.now(timezone.utc)


def stamp(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse_stamp(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def clean(text):
    """Drop anything that looks like a password before text is stored."""
    return _SECRET.sub(lambda m: m.group(0).split("=")[0] + "=***", text or "")


@dataclass
class StepRecord:
    name: str
    title: str
    status: str = OK
    started_at: str = ""
    ended_at: str = ""
    seconds: float = 0.0
    summary: str = ""
    details: dict = field(default_factory=dict)
    output_tail: list = field(default_factory=list)

    @property
    def ok(self):
        return self.status == OK

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, data):
        return cls(**{k: data[k] for k in cls.__dataclass_fields__ if k in data})


def tail(text, lines=TAIL_LINES):
    kept = [line.rstrip() for line in (text or "").splitlines() if line.strip()]
    return [clean(line) for line in kept[-lines:]]


def run_command(argv, *, cwd=None, timeout=None, env=None):
    """Run a command, return (exit_code, output). A timeout is exit code 124, a missing program 127."""
    try:
        done = subprocess.run(argv, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=timeout)
        return done.returncode, done.stdout or ""
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout.decode("utf-8", "replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        return 124, out + f"\nTimed out after {timeout} s."
    except FileNotFoundError:
        return 127, f"Program not found: {argv[0]}"


def timed_step(name, title, body, clock=utc_now):
    """Run body() -> (ok, summary, details, output) and return a StepRecord. A crash becomes a failed record."""
    started = clock()
    try:
        ok, summary, details, output = body()
        status = OK if ok else FAIL
    except Exception as exc:  # noqa: BLE001 - a failed step must be recorded, not lost
        status, summary, details, output = FAIL, f"{type(exc).__name__}: {clean(str(exc))}"[:SUMMARY_MAX], {}, ""
    ended = clock()
    return StepRecord(name, title, status, stamp(started), stamp(ended), round((ended - started).total_seconds(), 2),
                      summary[:SUMMARY_MAX], details or {}, tail(output))


def write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
    return path


def safe_name(text):
    """A run id such as 'manual__2026-12-06T10:00:00+00:00' as a folder name that works on every system."""
    return re.sub(r"[^A-Za-z0-9._-]+", "-", text).strip("-") or "run"


def python_executable():
    return sys.executable
