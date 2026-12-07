"""Spark settings of the streaming job (decision D51).

spark.sql.shuffle.partitions: Spark's default is 200. In local mode that means 200 tiny tasks per stage for every
micro-batch, and the first real run showed batches taking 5-12 s on a 2 s trigger. A small number is right for one machine.
SPARK_SHUFFLE_PARTITIONS sets it (default 4).

Stateful queries (the de-duplication) keep the partition count in their checkpoint: a changed setting only reaches them
after the checkpoint folder is removed (data/lake/_checkpoints; see the README).

spark.ui.showConsoleProgress=false: the progress bar ("[Stage 3:> (16 + 16) / 200]") writes into the same console as the
log lines and breaks them.
"""
from src.common.errors import env_int

DEFAULT_SHUFFLE_PARTITIONS = 4


def spark_settings():
    """The settings as {key: value text}, read from the environment."""
    return {
        "spark.sql.shuffle.partitions": str(env_int("SPARK_SHUFFLE_PARTITIONS", DEFAULT_SHUFFLE_PARTITIONS, minimum=1)),
        "spark.ui.showConsoleProgress": "false",
    }


def configure(builder, settings=None):
    """Apply the settings to a SparkSession.builder and return it."""
    for key, value in (settings or spark_settings()).items():
        builder = builder.config(key, value)
    return builder
