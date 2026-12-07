"""The Kafka connector in the image, the compose wiring and the error code (first real run, v8.1 -> v8.2)."""
import importlib.util
import re
from pathlib import Path

import yaml

from src.common.errors import CATALOGUE, ConfigError, classify_exception, connector_incomplete

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("spark_jars", ROOT / "scripts" / "spark_jars.py")
spark_jars = importlib.util.module_from_spec(spec)
spec.loader.exec_module(spark_jars)

DOCKERFILE = (ROOT / ".devcontainer/Dockerfile").read_text(encoding="utf-8")
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
README = (ROOT / "README.md").read_text(encoding="utf-8")


def touch(folder, *names):
    folder.mkdir(parents=True, exist_ok=True)
    for name in names:
        (folder / name).write_bytes(b"jar")
    return folder


GOOD = ("spark-sql-kafka-0-10_2.13-4.2.0.jar", "spark-token-provider-kafka-0-10_2.13-4.2.0.jar",
        "kafka-clients-3.9.1.jar", "commons-pool2-2.12.1.jar")


# ---- artifact names -------------------------------------------------------------------------------------
def test_artifact_names_keep_the_scala_suffix():
    assert spark_jars.artifact("spark-token-provider-kafka-0-10_2.13-4.2.0.jar") == "spark-token-provider-kafka-0-10_2.13"
    assert spark_jars.artifact("spark-sql-kafka-0-10_2.13-4.2.0.jar") == "spark-sql-kafka-0-10_2.13"
    assert spark_jars.artifact("kafka-clients-3.9.1.jar") == "kafka-clients"
    assert spark_jars.artifact("zstd-jni-1.5.6-4.jar") == "zstd-jni"
    assert spark_jars.artifact("README.txt") is None


# ---- the build-time check -------------------------------------------------------------------------------
def test_check_passes_when_every_required_jar_is_there_once(tmp_path):
    assert spark_jars.problems(touch(tmp_path, *GOOD)) == []


def test_check_names_a_missing_jar(tmp_path):
    folder = touch(tmp_path, *[g for g in GOOD if "token-provider" not in g])
    assert spark_jars.problems(folder) == ["missing: spark-token-provider-kafka-0-10_2.13"]
    assert spark_jars.main(["check", str(folder)]) == 1


def test_the_v81_filter_would_have_been_caught(tmp_path):
    """v8.1 asked Maven for 'spark-token-provider-kafka-0-10' (no Scala suffix): it matched nothing, so the jar never arrived."""
    from_maven = touch(tmp_path / "maven", *GOOD)
    wrongly_filtered = [p for p in from_maven.glob("*.jar") if p.name.startswith(("kafka-clients", "commons-pool2"))]
    target = touch(tmp_path / "pyspark_jars", *[p.name for p in wrongly_filtered])
    assert "missing: spark-token-provider-kafka-0-10_2.13" in spark_jars.problems(target)
    assert "missing: spark-sql-kafka-0-10_2.13" in spark_jars.problems(target)


def test_a_connector_jar_on_the_classpath_twice_fails_the_check(tmp_path):
    folder = touch(tmp_path, *GOOD, "spark-sql-kafka-0-10_2.13-4.1.0.jar")
    assert any(i.startswith("present more than once") for i in spark_jars.problems(folder))


def test_install_copies_missing_artifacts_and_skips_those_pyspark_already_has(tmp_path):
    source = touch(tmp_path / "maven", *GOOD, "slf4j-api-2.0.16.jar")
    destination = touch(tmp_path / "jars", "slf4j-api-2.0.17.jar", "commons-pool2-2.11.1.jar")
    copied = spark_jars.install(source, destination)
    assert "slf4j-api-2.0.16.jar" not in copied and "commons-pool2-2.12.1.jar" not in copied
    assert {p.name for p in destination.glob("*.jar")} >= {"spark-sql-kafka-0-10_2.13-4.2.0.jar", "kafka-clients-3.9.1.jar",
                                                          "slf4j-api-2.0.17.jar", "commons-pool2-2.11.1.jar"}
    assert spark_jars.problems(destination) == []


# ---- the Dockerfile -------------------------------------------------------------------------------------
def test_the_dockerfile_uses_one_mechanism_and_checks_it():
    assert "PYSPARK_SUBMIT_ARGS" not in DOCKERFILE and "--jars" not in DOCKERFILE
    assert "curl -fL" not in DOCKERFILE and "maven2/org/apache/spark" not in DOCKERFILE
    assert "spark-token-provider-kafka-0-10," not in DOCKERFILE            # the v8.1 mistake
    assert "-DincludeScope=runtime" in DOCKERFILE
    assert "spark-sql-kafka-0-10_2.13" in DOCKERFILE and "4.2.0" in DOCKERFILE
    install, check = DOCKERFILE.index("spark_jars.py install"), DOCKERFILE.index("spark_jars.py check")
    assert install < check < DOCKERFILE.index("apt-get purge -y maven")      # a failed check stops the build before cleanup
    assert "COPY scripts/spark_jars.py" in DOCKERFILE


def test_the_required_jars_in_the_check_match_what_the_preflight_loads():
    from src.streaming.liveness import KAFKA_CLASSES
    assert any("sql.kafka010" in c for c in KAFKA_CLASSES) and any("spark.kafka010.KafkaConfigUpdater" in c for c in KAFKA_CLASSES)
    assert any("kafka.clients" in c for c in KAFKA_CLASSES) and any("pool2" in c for c in KAFKA_CLASSES)
    assert set(spark_jars.REQUIRED) == {"spark-sql-kafka-0-10_2.13", "spark-token-provider-kafka-0-10_2.13", "kafka-clients", "commons-pool2"}


def test_no_airflow_dag_reads_kafka_through_spark():
    for dag in (ROOT / "src/airflow/dags").glob("*.py"):
        text = dag.read_text(encoding="utf-8")
        assert 'format("kafka")' not in text and "spark-sql-kafka" not in text, dag.name
    assert "spark-sql-kafka" not in (ROOT / "airflow/Dockerfile").read_text(encoding="utf-8").split("# No Spark")[0]


# ---- compose --------------------------------------------------------------------------------------------
def test_every_project_service_runs_from_the_workspace_folder():
    for name in ("dev", "pipeline", "monitor", "init"):
        assert COMPOSE["services"][name]["working_dir"] == "/workspaces/capstone", name


def test_the_test_stack_does_not_override_working_dir():
    test = yaml.safe_load((ROOT / "docker-compose.test.yml").read_text(encoding="utf-8"))
    assert "working_dir" not in test["services"]["dev"]


def test_the_pipeline_is_supervised_and_not_restarted_by_docker():
    service = COMPOSE["services"]["pipeline"]
    assert service["restart"] == "no"
    assert "scripts/supervise.py" in service["command"] and "src.streaming.pipeline" in service["command"]


def test_all_services_that_use_the_dev_image_can_be_built():
    for name in ("dev", "pipeline", "monitor", "init"):
        assert COMPOSE["services"][name]["build"]["dockerfile"] == ".devcontainer/Dockerfile", name


def test_the_default_starting_offsets_is_earliest_everywhere():
    assert COMPOSE["x-pipeline-env"]["KAFKA_STARTING_OFFSETS"] == "${KAFKA_STARTING_OFFSETS:-earliest}"
    assert re.search(r"^KAFKA_STARTING_OFFSETS=earliest$", (ROOT / ".env.example").read_text(encoding="utf-8"), re.M)


# ---- the error code -------------------------------------------------------------------------------------
def test_missing_connector_class_is_a_configuration_error_with_exit_code_2():
    error = connector_incomplete(["org/apache/spark/kafka010/KafkaConfigUpdater"])
    assert isinstance(error, ConfigError) and error.code == "E-CFG-006" and error.exit_code == 2
    assert "org.apache.spark.kafka010.KafkaConfigUpdater" in error.message
    assert "docker compose build dev pipeline monitor init" in error.hint
    assert "E-CFG-006" in CATALOGUE


def test_the_exact_first_run_failure_is_classified_as_e_cfg_006():
    exc = RuntimeError("java.lang.NoClassDefFoundError: org/apache/spark/kafka010/KafkaConfigUpdater\n"
                       "Caused by: java.lang.ClassNotFoundException: org.apache.spark.kafka010.KafkaConfigUpdater")
    known = classify_exception(exc)
    assert known.code == "E-CFG-006" and known.exit_code == 2
    assert classify_exception(RuntimeError("NoClassDefFoundError: com/example/Other")) is None


def test_the_readme_lists_the_new_code_and_its_troubleshooting_rows():
    assert "`E-CFG-006`" in README and "NoClassDefFoundError" in README and "_spark_metadata" in README
    assert "docker compose build dev pipeline monitor init" in README
