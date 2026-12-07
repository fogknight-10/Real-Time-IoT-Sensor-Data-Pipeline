"""The simulator must say what really happened to the events it sent."""
import json

import pytest

from src.common.errors import ConfigError, DependencyError
from src.simulator import simulator


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    simulator._STOP = False
    monkeypatch.setattr(simulator, "check_kafka", lambda *a, **k: None)
    yield
    simulator._STOP = False


class _Err:
    def __init__(self, name="_MSG_TIMED_OUT"): self._n = name
    def name(self): return self._n
    def str(self): return f"fake {self._n}"


class _Msg:
    def topic(self): return "t"
    def partition(self): return 0
    def offset(self): return 1


def fake_producer(behaviour):
    class FakeProducer:
        def __init__(self, conf):
            self.conf, self.queue = conf, []
            FakeProducer.last = self
        def produce(self, topic, key=None, value=None, callback=None):
            if behaviour == "buffer_full":
                raise BufferError("queue full")
            self.queue.append(callback)
        def poll(self, timeout=0):
            callbacks, self.queue = self.queue, []
            for cb in callbacks:
                cb(None if behaviour == "ok" else _Err(), _Msg())
            if behaviour == "broker_down":
                self.conf["error_cb"](_Err("_ALL_BROKERS_DOWN"))
            return len(callbacks)
        def flush(self, timeout=None):
            self.poll()
            return 0
    return FakeProducer


def args_for(tmp_path, *extra):
    return simulator.parse_args(["--rate", "200", "--duration", "0.3", "--run-dir", str(tmp_path / "runs"), *extra])


def test_reference_data_problems_are_plain_config_errors(tmp_path):
    from src.common.reference import load_reference
    with pytest.raises(ConfigError) as missing:
        load_reference(tmp_path)
    assert missing.value.code == "E-CFG-002"
    (tmp_path / "sensor_types.csv").write_text("wrong,header\n", encoding="utf-8")
    with pytest.raises(ConfigError) as broken:
        load_reference(tmp_path)
    assert broken.value.code == "E-CFG-003" and "sensor_types.csv" in broken.value.message


def test_success_reports_the_number_of_events_and_writes_a_manifest(monkeypatch, tmp_path):
    monkeypatch.setattr(simulator, "Producer", fake_producer("ok"))
    sent = simulator.run_simulator(args_for(tmp_path, "--seed", "1", "--malformed-pct", "20", "--late-pct", "10"))
    assert sent > 0
    (path,) = (tmp_path / "runs").glob("*.json")
    doc = json.loads(path.read_text(encoding="utf-8"))
    assert doc["events_queued"] == sent and doc["events_not_delivered"] == 0
    assert doc["expected_after_pipeline"]["dlq_total"] > 0
    assert sum(doc["delivered"].values()) == sent


def test_events_that_kafka_never_confirms_are_reported_not_hidden(monkeypatch, tmp_path):
    monkeypatch.setattr(simulator, "Producer", fake_producer("fail"))
    with pytest.raises(DependencyError) as caught:
        simulator.run_simulator(args_for(tmp_path))
    assert caught.value.code == "E-DEP-005" and "fake _MSG_TIMED_OUT" in caught.value.message
    assert list((tmp_path / "runs").glob("*.json")), "a manifest is written even when delivery fails"


def test_a_full_send_queue_is_handled_and_reported(monkeypatch, tmp_path):
    monkeypatch.setattr(simulator, "Producer", fake_producer("buffer_full"))
    with pytest.raises(DependencyError) as caught:
        simulator.run_simulator(args_for(tmp_path))
    assert caught.value.code == "E-DEP-005"


def test_a_long_kafka_outage_stops_the_simulator_with_a_clear_message(monkeypatch, tmp_path):
    monkeypatch.setattr(simulator, "Producer", fake_producer("broker_down"))
    args = args_for(tmp_path, "--kafka-timeout", "0.1", "--duration", "5")
    with pytest.raises(DependencyError) as caught:
        simulator.run_simulator(args)
    assert caught.value.code == "E-DEP-001"


def test_kafka_timeout_must_be_positive(tmp_path):
    with pytest.raises(SystemExit):
        simulator.parse_args(["--kafka-timeout", "0"])


# ---- first real run: Docker Desktop showed "Debug this Compose error" after a good run
def test_main_exits_zero_when_every_event_is_delivered_and_non_zero_when_some_are_not(monkeypatch, tmp_path):
    from src.simulator import simulator
    monkeypatch.setattr(simulator, "run_simulator", lambda args: 15000)        # it returns the number of events sent
    assert simulator.main(["--run-dir", str(tmp_path)]) == 0                    # was 15000 (exit code 15000 & 255 = 152)
    from src.common.errors import DependencyError

    def lost(args):
        raise DependencyError("E-DEP-005", "3 of 10 events were not delivered to Kafka.", "Check Kafka.")
    monkeypatch.setattr(simulator, "run_simulator", lost)
    assert simulator.main(["--run-dir", str(tmp_path)]) == 3

