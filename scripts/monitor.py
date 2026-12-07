"""Consumer lag and component health monitor. Runs beside the streaming job and writes to SQL Server.

    python scripts/monitor.py          # keeps running, one check every MONITOR_INTERVAL_SECONDS (default 10)
    python scripts/monitor.py --once   # one check, printed, then stops

Docker: docker compose --profile pipeline up -d monitor
It never stops because a component is down: a failed check is a result (ok = 0), not an error.
"""
import argparse
import os
import sys
import time
from pathlib import Path

import _common  # noqa: F401

from src.common.errors import ROOT, env_int, run_cli
from src.streaming.liveness import heartbeat_path
from src.monitoring.health import Monitor
from src.serving.db import connect


def build_monitor():
    from confluent_kafka import Consumer

    topic = os.getenv("RAW_TOPIC", "iot.sensor.raw")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    lake = Path(os.getenv("LAKE_ROOT") or ROOT / "data" / "lake")

    def consumer():
        return Consumer({"bootstrap.servers": bootstrap, "group.id": "iot-monitor", "enable.auto.commit": False,
                         "log_level": 0, "socket.timeout.ms": 5000, "session.timeout.ms": 10000})

    return Monitor(topic, lake / "_checkpoints" / "serve_facts", consumer, lambda: connect(autocommit=False, timeout=5),
                   heartbeat_path=heartbeat_path(lake),
                   heartbeat_stale_seconds=env_int("HEARTBEAT_STALE_SECONDS", 25, minimum=5))


def describe(outcome):
    lag = outcome["lag"]
    lag_text = "lag not measured" if lag is None else f"lag {lag.messages} messages, oldest waited {lag.seconds:.1f} s"
    parts = ", ".join(f"{name} {'OK' if ok else 'DOWN'}" for name, ok, _ in outcome["results"])
    return f"{outcome['time']} UTC  {parts}  |  {lag_text}  |  written {outcome['written']}, waiting to write {outcome['pending']}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--once", action="store_true", help="run one check and stop")
    args = parser.parse_args()
    interval = env_int("MONITOR_INTERVAL_SECONDS", 10, minimum=1)
    monitor = build_monitor()
    while True:
        started = time.monotonic()
        print(describe(monitor.run_once()), flush=True)
        if args.once:
            return
        time.sleep(max(0.0, interval - (time.monotonic() - started)))


if __name__ == "__main__":
    sys.exit(run_cli(main, "monitor"))
