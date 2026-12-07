"""Run a command and restart it when it fails, except for failures that a restart cannot fix.

    python scripts/supervise.py [--max-restarts 5] [--delay 5] -- python -m src.streaming.pipeline

Exit code 2 (a setting, file or image problem, for example E-CFG-006) is permanent: it stops here at once and the container
exits with 2. Codes 1 (unexpected) and 3 (a dependency such as Kafka or SQL Server is down) are retried, up to --max-restarts
times. 0 and a stop request (130, SIGTERM) end the run normally. Docker's own restart policy cannot tell exit codes apart,
which is why the compose file uses restart: "no" and this script (decision D49).
"""
import argparse
import signal
import subprocess
import sys
import time

PERMANENT = (2,)
NORMAL = (0, 130, 143)


def supervise(command, max_restarts=5, delay=5.0, run=subprocess.run, sleep=time.sleep, out=sys.stderr):
    """Returns the exit code the container should end with."""
    attempt = 0
    while True:
        code = run(command).returncode
        if code in NORMAL:
            return 0 if code != 130 else 130
        if code in PERMANENT:
            print(f"supervise: exit code {code} is a configuration or image problem; not restarting. "
                  "Read the message above (ERROR [E-...]) and fix it.", file=out)
            return code
        if attempt >= max_restarts:
            print(f"supervise: stopped with exit code {code} after {attempt} restart(s); giving up.", file=out)
            return code
        attempt += 1
        print(f"supervise: exit code {code}; restart {attempt} of {max_restarts} in {delay:g} s.", file=out)
        sleep(delay)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--max-restarts", type=int, default=5)
    parser.add_argument("--delay", type=float, default=5.0, help="seconds between restarts")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="-- followed by the command")
    args = parser.parse_args(argv)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("give the command after --")
    process = {}

    def forward(signum, frame):  # docker stop sends SIGTERM to this process: pass it on so the job shuts down cleanly
        child = process.get("child")
        if child is not None and child.poll() is None:
            child.send_signal(signum)

    signal.signal(signal.SIGTERM, forward)
    signal.signal(signal.SIGINT, forward)

    def run(cmd):
        process["child"] = subprocess.Popen(cmd)
        return subprocess.CompletedProcess(cmd, process["child"].wait())

    return supervise(command, args.max_restarts, args.delay, run=run)


if __name__ == "__main__":
    sys.exit(main())
