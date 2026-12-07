import json
import random
from datetime import datetime, timezone
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from src.common.reference import default_reference
from src.data_quality.event_validation import validate_event
from src.simulator.simulator import (
    MALFORMED_KINDS,
    SIM_PATTERNS,
    FaultPlan,
    Manifest,
    break_event,
    check_patterns,
    make_event,
    parse_args,
    push_out_of_range,
)

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "src" / "contracts" / "sensor_event.schema.json"
REFERENCE = default_reference()
DEVICES = REFERENCE.active_devices()


@pytest.fixture(scope="module")
def schema_validator():
    return Draft202012Validator(json.loads(SCHEMA_PATH.read_text(encoding="utf-8")))


def one_device(sensor_type):
    return next(d for d in DEVICES.values() if d.sensor_type == sensor_type)


@pytest.mark.parametrize("sensor_type", list(REFERENCE.sensor_types))
def test_generated_event_matches_contract_and_the_registry(sensor_type, schema_validator):
    device = one_device(sensor_type)
    event = make_event(device, REFERENCE.sensor_types, rng=random.Random(5))
    assert list(schema_validator.iter_errors(event)) == []
    assert validate_event(event, DEVICES)["valid"] is True
    sensor = REFERENCE.sensor_types[sensor_type]
    assert event["unit"] == sensor.unit
    assert sensor.min_value <= event["value"] <= sensor.max_value
    assert (event["device_id"], event["site_id"], event["sensor_type"]) == (
        device.device_id, device.site_id, device.sensor_type)


def test_every_sensor_type_has_a_simulation_pattern():
    check_patterns(REFERENCE.sensor_types)
    assert set(SIM_PATTERNS) == set(REFERENCE.sensor_types)


def test_a_missing_pattern_is_a_plain_config_error():
    extra = dict(REFERENCE.sensor_types)
    extra["pressure"] = extra["power"]
    with pytest.raises(ValueError, match="pressure"):
        check_patterns(extra)


def test_generated_events_have_unique_uuids():
    device = one_device("humidity")
    ids = {make_event(device, REFERENCE.sensor_types, rng=random.Random(i))["event_id"] for i in range(50)}
    assert len(ids) == 50


def test_event_timestamp_is_normalized_to_utc():
    device = one_device("co2")
    stamp = datetime(2026, 10, 20, 8, 0, tzinfo=timezone.utc)
    assert make_event(device, REFERENCE.sensor_types, event_ts=stamp)["event_ts"] == "2026-10-20T08:00:00.000Z"


def test_naive_timestamp_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        make_event(one_device("co2"), REFERENCE.sensor_types, event_ts=datetime(2026, 10, 20, 8, 0))


@pytest.mark.parametrize("kind,expected", list(MALFORMED_KINDS.items()))
def test_each_malformed_kind_gets_the_reason_code_the_manifest_promises(kind, expected):
    rng = random.Random(3)
    for _ in range(40):  # break_event picks a random field, so try several
        event = make_event(one_device("temperature"), REFERENCE.sensor_types, rng=rng)
        result = validate_event(break_event(event, kind, rng), DEVICES)
        assert result["valid"] is False
        if kind in ("wrong_type", "bad_timestamp", "unknown_sensor_type"):
            assert result["reason_code"] == expected
    # missing / null fields: the code depends on which field was hit, but it is always one of these
    assert expected in {"MISSING_FIELD", "NULL_VALUE", "WRONG_TYPE", "BAD_TIMESTAMP", "UNKNOWN_SENSOR_TYPE"}


def test_missing_and_null_fields_are_reported_as_missing_and_null():
    rng = random.Random(8)
    event = make_event(one_device("power"), REFERENCE.sensor_types, rng=rng)
    assert validate_event(break_event(event, "missing_field", rng), DEVICES)["reason_code"] == "MISSING_FIELD"
    assert validate_event(break_event(event, "null_field", rng), DEVICES)["reason_code"] == "NULL_VALUE"


@pytest.mark.parametrize("sensor_type", list(REFERENCE.sensor_types))
def test_out_of_range_events_are_rejected_for_range(sensor_type):
    event = make_event(one_device(sensor_type), REFERENCE.sensor_types, rng=random.Random(1))
    pushed = push_out_of_range(event, REFERENCE.sensor_types[sensor_type])
    assert validate_event(pushed, DEVICES)["reason_code"] == "OUT_OF_RANGE"


def test_fault_plan_matches_the_requested_shares():
    plan = FaultPlan(late=2, duplicate=1, malformed=1, out_of_range=1)
    rng = random.Random(11)
    draws = [plan.draw(rng) for _ in range(100_000)]
    for kind, share in (("late", 2), ("duplicate", 1), ("malformed", 1), ("out_of_range", 1)):
        assert abs(draws.count(kind) / len(draws) * 100 - share) < 0.15, kind
    assert abs(draws.count(None) / len(draws) * 100 - 95) < 0.3


@pytest.mark.parametrize("shares", [(-1, 0, 0, 0), (60, 30, 20, 0)])
def test_fault_plan_rejects_impossible_shares(shares):
    with pytest.raises(ValueError):
        FaultPlan(*shares)


def test_manifest_turns_confirmed_events_into_expected_pipeline_counts():
    m = Manifest()
    m.delivered[("normal", "")] = 90
    m.delivered[("late", "")] = 2
    m.delivered[("duplicate", "")] = 1
    m.delivered[("malformed", "bad_timestamp")] = 2
    m.delivered[("malformed", "null_field")] = 1
    m.delivered[("out_of_range", "")] = 3
    expected = m.expected()
    assert expected["dlq_by_reason_code"] == {"BAD_TIMESTAMP": 2, "NULL_VALUE": 1, "OUT_OF_RANGE": 3}
    assert expected["dlq_total"] == 6 and expected["late_events"] == 2
    assert expected["duplicates_dropped"] == 1 and expected["valid_unique_events"] == 92


def test_each_site_has_the_same_mix_of_sensor_types():
    mix = {}
    for d in DEVICES.values():
        mix.setdefault(d.site_id, {}).setdefault(d.sensor_type, 0)
        mix[d.site_id][d.sensor_type] += 1
    assert len(mix) == 5 and all(v == {"temperature": 25, "humidity": 25, "co2": 25, "power": 25} for v in mix.values())


def test_simulator_arguments_accept_valid_values(monkeypatch):
    for name in ("SIM_PCT_LATE", "SIM_PCT_DUPLICATE", "SIM_PCT_MALFORMED", "SIM_PCT_OUT_OF_RANGE", "SIM_EVENTS_PER_SECOND"):
        monkeypatch.delenv(name, raising=False)   # a developer's .env must not change the defaults under test
    args = parse_args(["--bootstrap-servers", "localhost:9092", "--topic", "iot.sensor.test",
                       "--rate", "2", "--duration", "5", "--seed", "7"])
    assert (args.bootstrap_servers, args.topic, args.rate, args.duration, args.seed) == (
        "localhost:9092", "iot.sensor.test", 2, 5, 7)
    assert (args.late_pct, args.duplicate_pct, args.malformed_pct, args.out_of_range_pct) == (2, 1, 1, 1)


@pytest.mark.parametrize("arguments", [
    ["--rate", "0"], ["--rate", "-1"], ["--duration", "-1"], ["--topic", "   "],
    ["--late-pct", "-1"], ["--late-pct", "99", "--malformed-pct", "5"], ["--late-delay-seconds", "0"],
    ["--late-delay-seconds", "120"],        # not more than the 2-minute watermark
])
def test_simulator_rejects_invalid_arguments(arguments):
    with pytest.raises(SystemExit):
        parse_args(arguments)


def test_late_delay_follows_the_watermark_setting(monkeypatch):
    monkeypatch.delenv("SIM_LATE_DELAY_SECONDS", raising=False)
    monkeypatch.setenv("EVENT_WATERMARK", "5 minutes")
    assert parse_args([]).late_delay_seconds == 360          # watermark + 60 s
    with pytest.raises(SystemExit):
        parse_args(["--late-delay-seconds", "200"])           # inside the 300 s watermark
    monkeypatch.setenv("EVENT_WATERMARK", "2 minutes")
    assert parse_args([]).late_delay_seconds == 180


# ---- D45: extra-field injection
class _FakeProducer:
    """Confirms every message at once and keeps what was sent."""
    sent = []

    def __init__(self, config):
        _FakeProducer.sent = []

    def produce(self, topic, key=None, value=None, callback=None):
        _FakeProducer.sent.append(value.decode("utf-8"))
        callback(None, None)

    def poll(self, _t):
        return 0

    def flush(self, _t=None):
        return 0


def _run_fake(monkeypatch, tmp_path, *extra):
    from src.simulator import simulator
    monkeypatch.setattr(simulator, "Producer", _FakeProducer)
    monkeypatch.setattr(simulator, "check_kafka", lambda *a, **k: None)
    args = parse_args(["--rate", "20000", "--duration", "1.5", "--seed", "5", "--run-dir", str(tmp_path),
                       "--late-pct", "5", "--duplicate-pct", "5", "--malformed-pct", "5", "--out-of-range-pct", "5", *extra])
    simulator.run_simulator(args)
    manifest = json.loads(next(tmp_path.glob("*.json")).read_text(encoding="utf-8"))
    return manifest, list(_FakeProducer.sent)


def test_extra_field_option_defaults_to_zero_and_is_validated(monkeypatch):
    monkeypatch.delenv("SIM_PCT_EXTRA_FIELD", raising=False)
    assert parse_args([]).extra_field_pct == 0
    monkeypatch.setenv("SIM_PCT_EXTRA_FIELD", "7")
    assert parse_args([]).extra_field_pct == 7
    for bad in ("-1", "101"):
        with pytest.raises(SystemExit):
            parse_args(["--extra-field-pct", bad])


def test_extra_field_draw_respects_the_share_and_uses_no_randomness_at_zero():
    from src.simulator.simulator import extra_field_chosen
    rng = random.Random(3)
    hits = sum(extra_field_chosen(rng, 10) for _ in range(100_000))
    assert abs(hits / 1000 - 10) < 0.5
    untouched = random.Random(9)
    assert not extra_field_chosen(untouched, 0) and untouched.random() == random.Random(9).random()


def test_only_valid_on_time_events_carry_the_extra_field_and_the_manifest_counts_them(monkeypatch, tmp_path):
    manifest, sent = _run_fake(monkeypatch, tmp_path, "--extra-field-pct", "20")
    with_field = [json.loads(p) for p in sent if p.startswith("{") and '"firmware"' in p]
    assert with_field and all(e["firmware"] == "sim-1.0" for e in with_field)
    for event in with_field:
        assert validate_event(event, DEVICES)["valid"] is True   # the extra key does not make it invalid
        assert abs((datetime.now(timezone.utc) - datetime.fromisoformat(event["event_ts"].replace("Z", "+00:00"))).total_seconds()) < 60
    # the share is of the valid, on-time events: normal plus extra_field
    delivered = manifest["delivered"]
    on_time = delivered.get("normal", 0) + delivered["extra_field"]
    assert abs(delivered["extra_field"] / on_time * 100 - 20) < 3
    expected = manifest["expected_after_pipeline"]
    assert expected["extra_fields_dropped"] == delivered["extra_field"] == len(with_field)
    # extra-field events still count as valid unique events
    assert expected["valid_unique_events"] == on_time + delivered["late"]
    # never on malformed, late or duplicate events: late events are older than the watermark
    late_with_field = [e for e in with_field if (datetime.now(timezone.utc) - datetime.fromisoformat(e["event_ts"].replace("Z", "+00:00"))).total_seconds() > 120]
    assert not late_with_field
    ids = [e["event_id"] for e in with_field]
    assert len(ids) == len(set(ids)) and all(sent.count(p) == 1 for p in sent if '"firmware"' in p)


def test_default_run_injects_no_extra_field(monkeypatch, tmp_path):
    manifest, sent = _run_fake(monkeypatch, tmp_path)
    assert not any('"firmware"' in p for p in sent)
    assert manifest["expected_after_pipeline"]["extra_fields_dropped"] == 0
