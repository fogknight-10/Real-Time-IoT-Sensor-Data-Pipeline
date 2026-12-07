"""Spark settings of the streaming job (decision D51)."""
import re
from pathlib import Path

import pytest

from src.common.errors import ConfigError
from src.streaming.spark_settings import DEFAULT_SHUFFLE_PARTITIONS, configure, spark_settings

ROOT = Path(__file__).resolve().parents[2]


def test_defaults_are_a_small_partition_count_and_no_console_progress_bar(monkeypatch):
    monkeypatch.delenv("SPARK_SHUFFLE_PARTITIONS", raising=False)
    settings = spark_settings()
    assert DEFAULT_SHUFFLE_PARTITIONS == 4 and settings["spark.sql.shuffle.partitions"] == "4"
    assert settings["spark.ui.showConsoleProgress"] == "false"


def test_the_partition_count_comes_from_the_environment_and_is_validated(monkeypatch):
    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "8")
    assert spark_settings()["spark.sql.shuffle.partitions"] == "8"
    for bad in ("0", "-1", "many"):
        monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", bad)
        with pytest.raises(ConfigError):
            spark_settings()


def test_a_real_spark_session_gets_the_settings(monkeypatch):
    from pyspark.sql import SparkSession
    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "6")
    session = configure(SparkSession.builder.master("local[1]").appName("settings").config("spark.ui.enabled", "false")).getOrCreate()
    try:
        assert session.conf.get("spark.sql.shuffle.partitions") == "6"
        assert session.conf.get("spark.ui.showConsoleProgress") == "false"
    finally:
        session.stop()


def test_the_pipeline_builds_its_session_through_the_settings_and_the_variable_is_documented():
    pipeline = (ROOT / "src/streaming/pipeline.py").read_text(encoding="utf-8")
    assert "configure(SparkSession.builder" in pipeline and "spark_settings()" in pipeline
    assert "SPARK_SHUFFLE_PARTITIONS=4" in (ROOT / ".env.example").read_text(encoding="utf-8")
    assert re.search(r"SPARK_SHUFFLE_PARTITIONS:\s*\$\{SPARK_SHUFFLE_PARTITIONS:-4\}", (ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "SPARK_SHUFFLE_PARTITIONS" in readme and "_checkpoints" in readme.split("SPARK_SHUFFLE_PARTITIONS", 1)[1][:900]
