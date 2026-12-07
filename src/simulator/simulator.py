"""IoT sensor event simulator for the DEPI capstone (System Analysis sections 4.2 and 4.3).

Every active device in data/reference/devices.csv sends readings of its own sensor type,
one after the other, so each device sends the same number of events. A share of the
events is damaged on purpose (late, duplicate, malformed, out of range). When the run
ends, a manifest in data/sim_runs/ records exactly what was injected, so the dead-letter
KPI ("100% of injected invalid events captured") can be checked against the DLQ.
"""

import argparse
import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer

from src.common.errors import (
    ROOT, ConfigError, DependencyError, KAFKA_UNREACHABLE_HINT, duration_seconds, env_duration, run_cli,
)
from src.common.kafka_check import check_kafka
from src.common.reference import load_reference, reference_dir

# How each sensor type behaves in the simulation: mean and spread of the readings.
# Units and valid ranges are NOT here; they come from data/reference/sensor_types.csv.
SIM_PATTERNS = {
    "temperature": {"mean": 22.0, "spread": 4.0},
    "humidity": {"mean": 48.0, "spread": 12.0},
    "co2": {"mean": 650.0, "spread": 120.0},
    "power": {"mean": 850.0, "spread": 180.0},
}

FAULT_KINDS = ("late", "duplicate", "malformed", "out_of_range")
# The ways a malformed event can break the contract, and the reason code each one must get.
MALFORMED_KINDS = {
    "missing_field": "MISSING_FIELD",
    "null_field": "NULL_VALUE",
    "wrong_type": "WRONG_TYPE",
    "bad_timestamp": "BAD_TIMESTAMP",
    "unknown_sensor_type": "UNKNOWN_SENSOR_TYPE",
}
DEFAULT_RUN_DIR = ROOT / "data" / "sim_runs"

_STOP = False


def _request_stop(signum, frame):
    global _STOP
    _STOP = True


def format_timestamp(moment):
    if moment.tzinfo is None:
        raise ValueError("event timestamps must be timezone-aware")
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def check_patterns(sensor_types):
    """Every sensor type in the reference data needs a simulation pattern."""
    missing = [name for name in sensor_types if name not in SIM_PATTERNS]
    if missing:
        raise ConfigError(
            "E-CFG-003",
            f"The simulator has no pattern for sensor type(s): {', '.join(missing)}.",
            "Add the sensor type to SIM_PATTERNS in src/simulator/simulator.py.",
        )


def make_event(device, sensor_types, *, rng=None, event_ts=None):
    """One valid event for a Device, using the unit and range of its sensor type."""
    rng = rng or random
    sensor = sensor_types.get(device.sensor_type)
    if sensor is None:
        raise ValueError(f"unknown sensor_type: {device.sensor_type!r}")
    pattern = SIM_PATTERNS[device.sensor_type]
    value = rng.gauss(pattern["mean"], pattern["spread"])
    value = round(min(max(value, sensor.min_value), sensor.max_value), 3)
    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "device_id": device.device_id,
        "site_id": device.site_id,
        "sensor_type": device.sensor_type,
        "value": value,
        "unit": sensor.unit,
        "event_ts": format_timestamp(event_ts or datetime.now(timezone.utc)),
    }


def break_event(event, kind, rng):
    """Damage a valid event in the named way."""
    broken = dict(event)
    field = rng.choice(["device_id", "site_id", "sensor_type", "value", "unit", "event_ts"])
    if kind == "missing_field":
        del broken[field]
    elif kind == "null_field":
        broken[field] = None
    elif kind == "wrong_type":
        broken["value"] = str(event["value"])
    elif kind == "bad_timestamp":
        broken["event_ts"] = "yesterday"
    elif kind == "unknown_sensor_type":
        broken["sensor_type"] = "pressure"
    else:
        raise ValueError(f"unknown malformed kind: {kind!r}")
    return broken


def push_out_of_range(event, sensor):
    pushed = dict(event)
    pushed["value"] = round(sensor.max_value + abs(sensor.max_value - sensor.min_value) * 0.1 + 1, 3)
    return pushed


class FaultPlan:
    """Decides, for each event, whether to damage it and how. Percentages are shares of events."""

    def __init__(self, late=2.0, duplicate=1.0, malformed=1.0, out_of_range=1.0):
        shares = {"late": late, "duplicate": duplicate, "malformed": malformed, "out_of_range": out_of_range}
        if any(value < 0 for value in shares.values()) or sum(shares.values()) > 100:
            raise ValueError("fault percentages must be zero or more and add up to 100 or less")
        self.shares = shares

    def draw(self, rng):
        point = rng.random() * 100
        total = 0.0
        for kind in FAULT_KINDS:
            total += self.shares[kind]
            if point < total:
                return kind
        return None


EXTRA_FIELD = ("firmware", "sim-1.0")


def extra_field_chosen(rng, percent):
    """True for this share of events. Draws nothing when the share is 0, so seeded runs do not change."""
    return percent > 0 and rng.random() * 100 < percent


def add_extra_field(event):
    """A valid event plus one key that is not in the contract (the pipeline drops it and counts it)."""
    return {**event, EXTRA_FIELD[0]: EXTRA_FIELD[1]}


class Manifest:
    """What the run injected and what Kafka confirmed; the basis for reconciling with the DLQ."""

    def __init__(self):
        self.queued = Counter()      # tag -> events handed to Kafka
        self.delivered = Counter()   # tag -> events Kafka confirmed

    def expected(self):
        """Counts the pipeline should produce from the CONFIRMED events."""
        dlq = Counter()
        for (kind, detail), count in self.delivered.items():
            if kind == "malformed":
                dlq[MALFORMED_KINDS[detail]] += count
            elif kind == "out_of_range":
                dlq["OUT_OF_RANGE"] += count
        return {
            "dlq_by_reason_code": dict(dlq),
            "dlq_total": sum(dlq.values()),
            "late_events": self.delivered[("late", "")],
            "duplicates_dropped": self.delivered[("duplicate", "")],
            "valid_unique_events": sum(
                count for (kind, _d), count in self.delivered.items() if kind in ("normal", "late", "extra_field")
            ),
            "extra_fields_dropped": self.delivered[("extra_field", "")],
        }

    def as_dict(self):
        return {
            "queued": {f"{k}:{d}" if d else k: n for (k, d), n in sorted(self.queued.items())},
            "delivered": {f"{k}:{d}" if d else k: n for (k, d), n in sorted(self.delivered.items())},
            "expected_after_pipeline": self.expected(),
        }


def write_manifest(run_dir, run_id, args, started, stats, manifest, sent):
    folder = run_dir
    folder.mkdir(parents=True, exist_ok=True)
    document = {
        "run_id": run_id,
        "started_at": format_timestamp(started),
        "ended_at": format_timestamp(datetime.now(timezone.utc)),
        "topic": args.topic,
        "rate_events_per_second": args.rate,
        "seed": args.seed,
        "fault_percentages": {
            "late": args.late_pct, "duplicate": args.duplicate_pct,
            "malformed": args.malformed_pct, "out_of_range": args.out_of_range_pct,
        },
        "extra_field_pct": args.extra_field_pct,
        "late_delay_seconds": args.late_delay_seconds,
        "events_queued": sent,
        "events_delivered": stats.delivered,
        "events_not_delivered": stats.failed + stats.dropped,
        **manifest.as_dict(),
    }
    path = folder / f"{run_id}.json"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8", newline="\n")
    return path


_UNREACHABLE = {"_TRANSPORT", "_ALL_BROKERS_DOWN", "_RESOLVE", "_TIMED_OUT"}


class DeliveryStats:
    """Counts what Kafka really confirmed, not just what was queued."""

    def __init__(self, bootstrap, manifest=None):
        self.bootstrap = bootstrap
        self.manifest = manifest
        self.delivered = 0
        self.failed = 0
        self.dropped = 0
        self.first_error = None
        self.down_since = None
        self._last_warning = 0.0

    def on_delivery(self, err, message, tag=None):
        if err is None:
            self.delivered += 1
            self.down_since = None
            if self.manifest is not None and tag is not None:
                self.manifest.delivered[tag] += 1
            return
        self.failed += 1
        if self.first_error is None:
            self.first_error = err.str()
        logging.debug("Delivery failed topic=%s error=%s", message.topic(), err)

    def on_kafka_error(self, err):
        now = time.monotonic()
        if err.name() in _UNREACHABLE:
            if self.down_since is None:
                self.down_since = now
            if now - self._last_warning >= 10:
                self._last_warning = now
                logging.warning("Kafka is not reachable at %s; still retrying.", self.bootstrap)
        elif now - self._last_warning >= 10:
            self._last_warning = now
            logging.warning("Kafka reported: %s", err.str())


def run_simulator(args):
    """Publish events until the duration ends or a termination signal arrives."""
    global _STOP
    reference = load_reference(args.reference_dir)
    check_patterns(reference.sensor_types)
    # Interleave: first sensor 01 of every site and type, then sensor 02, ... so no single type or
    # site is sent in a block.
    devices = sorted(reference.active_devices().values(),
                     key=lambda d: (d.device_id[-2:], d.sensor_type, d.site_id))
    check_kafka(args.bootstrap_servers, [args.topic])

    plan = FaultPlan(args.late_pct, args.duplicate_pct, args.malformed_pct, args.out_of_range_pct)
    manifest = Manifest()
    stats = DeliveryStats(args.bootstrap_servers, manifest)
    librdkafka_log = logging.getLogger("librdkafka")
    librdkafka_log.setLevel(logging.DEBUG if args.log_level == "DEBUG" else logging.CRITICAL)
    producer = Producer({
        "bootstrap.servers": args.bootstrap_servers,
        "client.id": "depi-iot-simulator",
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 30000,
        "error_cb": stats.on_kafka_error,
        "logger": librdkafka_log,
    })
    rng = random.Random(args.seed)
    started = datetime.now(timezone.utc)
    run_id = f"{started:%Y%m%d-%H%M%S}-{uuid.UUID(int=rng.getrandbits(128), version=4).hex[:6]}"
    run_dir = args.run_dir
    sent = 0
    index = 0
    clock = time.monotonic()
    deadline = clock + args.duration if args.duration > 0 else None
    interval = 1.0 / args.rate
    due = clock

    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)
    logging.info("Run %s: %d devices to %s at %.2f events/sec", run_id, len(devices), args.topic, args.rate)

    def send(event_or_text, device, tag):
        nonlocal sent
        payload = event_or_text if isinstance(event_or_text, str) else json.dumps(
            event_or_text, separators=(",", ":"), ensure_ascii=False)
        for attempt in (1, 2):
            try:
                producer.produce(
                    args.topic, key=device.device_id.encode("utf-8"), value=payload.encode("utf-8"),
                    callback=lambda err, message, tag=tag: stats.on_delivery(err, message, tag),
                )
                sent += 1
                manifest.queued[tag] += 1
                return
            except BufferError:
                producer.poll(1.0)  # the local send queue is full: let it drain, then retry once
                if attempt == 2:
                    stats.dropped += 1

    aborting = False
    try:
        while not _STOP and (deadline is None or time.monotonic() < deadline):
            device = devices[index % len(devices)]
            index += 1
            fault = plan.draw(rng)
            sensor = reference.sensor_types[device.sensor_type]
            now = datetime.now(timezone.utc)
            event = make_event(device, reference.sensor_types, rng=rng,
                               event_ts=now - timedelta(seconds=args.late_delay_seconds) if fault == "late" else now)
            if fault == "malformed":
                detail = rng.choice(list(MALFORMED_KINDS))
                send(break_event(event, detail, rng), device, ("malformed", detail))
            elif fault == "out_of_range":
                send(push_out_of_range(event, sensor), device, ("out_of_range", ""))
            elif fault == "duplicate":
                send(event, device, ("normal", ""))
                send(event, device, ("duplicate", ""))
            elif fault == "late":
                send(event, device, ("late", ""))
            elif extra_field_chosen(rng, args.extra_field_pct):
                send(add_extra_field(event), device, ("extra_field", ""))
            else:
                send(event, device, ("normal", ""))
            producer.poll(0)
            if stats.down_since and time.monotonic() - stats.down_since > args.kafka_timeout:
                aborting = True
                raise DependencyError(
                    "E-DEP-001",
                    f"Kafka has been unreachable for more than {args.kafka_timeout:g} seconds "
                    f"({args.bootstrap_servers}); the simulator stopped.",
                    KAFKA_UNREACHABLE_HINT,
                )
            due += interval
            pause = due - time.monotonic()
            if pause > 0:
                time.sleep(min(pause, 0.5))
            elif pause < -1.0:
                due = time.monotonic()  # far behind (slow machine): do not try to catch up
    finally:
        outstanding = producer.flush(1 if aborting else 10)
        if sent:
            path = write_manifest(run_dir, run_id, args, started, stats, manifest, sent)
            logging.info("Run manifest written to %s", path)

    lost = stats.failed + stats.dropped + outstanding
    logging.info("Simulator stopped: %d queued, %d delivered, %d not delivered", sent, stats.delivered, lost)
    if lost or (sent and not stats.delivered):
        raise DependencyError(
            "E-DEP-005",
            f"{lost or sent} of {sent} events were not delivered to Kafka. "
            f"First problem: {stats.first_error or 'no confirmation received from Kafka'}.",
            f"Check that Kafka is running (docker compose ps) and that the topic "
            f"'{args.topic}' exists, then run the simulator again.",
        )
    return sent


def _percent(name, default):
    return float(os.getenv(name, default))


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("RAW_TOPIC", "iot.sensor.raw"))
    parser.add_argument("--reference-dir", default=str(reference_dir()),
                        help="Folder with sensor_types.csv, sites.csv and devices.csv")
    parser.add_argument("--rate", type=float, default=float(os.getenv("SIM_EVENTS_PER_SECOND", "1")),
                        help="Events per second over all devices (500 = one reading per device per second)")
    parser.add_argument("--duration", type=float, default=60.0, help="Seconds to run; 0 means until interrupted")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--late-pct", type=float, default=_percent("SIM_PCT_LATE", "2"),
                        help="Share of events sent late, in percent")
    parser.add_argument("--duplicate-pct", type=float, default=_percent("SIM_PCT_DUPLICATE", "1"))
    parser.add_argument("--malformed-pct", type=float, default=_percent("SIM_PCT_MALFORMED", "1"))
    parser.add_argument("--out-of-range-pct", type=float, default=_percent("SIM_PCT_OUT_OF_RANGE", "1"))
    parser.add_argument("--extra-field-pct", type=float, default=_percent("SIM_PCT_EXTRA_FIELD", "0"),
                        help="Share of valid, on-time events that carry one extra field (default 0); independent of the fault shares")
    watermark = duration_seconds(env_duration("EVENT_WATERMARK", "2 minutes"))
    parser.add_argument("--late-delay-seconds", type=float,
                        default=float(os.getenv("SIM_LATE_DELAY_SECONDS", watermark + 60)),
                        help=f"How old a late event is; must be more than the watermark ({watermark} s). Default: watermark + 60 s")
    parser.add_argument("--run-dir", type=Path, default=Path(os.getenv("SIM_RUN_DIR") or DEFAULT_RUN_DIR),
                        help="Folder for the run manifest")
    parser.add_argument("--kafka-timeout", type=float, default=30.0,
                        help="Seconds to keep retrying when Kafka is unreachable before stopping")
    parser.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    args = parser.parse_args(argv)
    if args.rate <= 0:
        parser.error("--rate must be greater than zero")
    if args.duration < 0:
        parser.error("--duration must be zero or greater")
    if args.kafka_timeout <= 0:
        parser.error("--kafka-timeout must be greater than zero")
    if args.late_delay_seconds <= watermark:
        parser.error(f"--late-delay-seconds must be more than the watermark ({watermark} s), "
                     "otherwise the events it makes are not late and the run manifest would be wrong")
    try:
        FaultPlan(args.late_pct, args.duplicate_pct, args.malformed_pct, args.out_of_range_pct)
    except ValueError as exc:
        parser.error(str(exc))
    if not 0 <= args.extra_field_pct <= 100:
        parser.error("--extra-field-pct must be between 0 and 100")
    if not args.topic.strip():
        parser.error("--topic must not be empty")
    return args


def _run_and_succeed(args):
    """Exit code 0 when every event was delivered. run_simulator raises when some were not, and returns the number
    sent, which run_cli would otherwise use as the exit code (a good run of 15000 events exited with 15000 & 255)."""
    run_simulator(args)
    return 0


def main(argv=None):
    args = parse_args(argv)
    logging.basicConfig(level=getattr(logging, args.log_level), format="%(asctime)s %(levelname)s %(message)s")
    return run_cli(lambda: _run_and_succeed(args), "simulator", bootstrap=args.bootstrap_servers)


if __name__ == "__main__":
    sys.exit(main())
