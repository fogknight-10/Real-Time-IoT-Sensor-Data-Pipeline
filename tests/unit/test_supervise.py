"""The restart supervisor: exit code 2 is permanent, 1 and 3 are retried, the rest ends normally (decision D49)."""
import importlib.util
import io
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("supervise", ROOT / "scripts" / "supervise.py")
supervise = importlib.util.module_from_spec(spec)
spec.loader.exec_module(supervise)


def fake_runner(codes):
    calls = []

    def run(command):
        calls.append(command)
        return subprocess.CompletedProcess(command, codes[min(len(calls) - 1, len(codes) - 1)])
    return run, calls


def run_supervised(codes, max_restarts=5):
    run, calls = fake_runner(codes)
    sleeps, out = [], io.StringIO()
    result = supervise.supervise(["job"], max_restarts, 5.0, run=run, sleep=sleeps.append, out=out)
    return result, len(calls), sleeps, out.getvalue()


def test_exit_code_2_is_not_retried():
    """First real run: a missing jar was retried 5 times and only hid the problem."""
    result, runs, sleeps, out = run_supervised([2])
    assert (result, runs, sleeps) == (2, 1, []) and "not restarting" in out


def test_unexpected_and_dependency_failures_are_retried_up_to_the_limit():
    for code in (1, 3):
        result, runs, sleeps, out = run_supervised([code])
        assert (result, runs) == (code, 6) and sleeps == [5.0] * 5 and "giving up" in out


def test_a_job_that_recovers_ends_normally():
    assert run_supervised([3, 1, 0])[:2] == (0, 3)


def test_a_permanent_error_after_a_transient_one_stops_at_once():
    assert run_supervised([3, 2, 0])[:2] == (2, 2)


def test_a_stop_request_ends_the_run_without_restarting():
    assert run_supervised([130]) [:2] == (130, 1)
    assert run_supervised([143])[:2] == (0, 1)


def test_the_real_script_passes_the_exit_code_through():
    for code, expected in ((0, 0), (2, 2)):
        done = subprocess.run([sys.executable, str(ROOT / "scripts" / "supervise.py"), "--max-restarts", "2", "--delay", "0",
                               "--", sys.executable, "-c", f"import sys; sys.exit({code})"], capture_output=True, text=True, timeout=60)
        assert done.returncode == expected


def test_the_real_script_retries_a_failing_command():
    done = subprocess.run([sys.executable, str(ROOT / "scripts" / "supervise.py"), "--max-restarts", "2", "--delay", "0",
                           "--", sys.executable, "-c", "import sys; sys.exit(1)"], capture_output=True, text=True, timeout=60)
    assert done.returncode == 1 and done.stderr.count("restart ") == 2
