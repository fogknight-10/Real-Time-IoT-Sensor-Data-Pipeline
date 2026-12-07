"""Install and check the Spark Kafka connector jars in PySpark's jars/ folder. Used by .devcontainer/Dockerfile.

    python scripts/spark_jars.py install SOURCE_DIR   # copy the jars Maven resolved, skipping artifacts PySpark already has
    python scripts/spark_jars.py check [JARS_DIR]     # exit 1 if a required jar is missing or present twice

Standalone on purpose: the Dockerfile runs it before the project code is copied into the image.
Artifact ids carry the Scala suffix (spark-token-provider-kafka-0-10_2.13), which is what the first real run missed.
"""
import re
import shutil
import sys
from pathlib import Path

REQUIRED = (
    "spark-sql-kafka-0-10_2.13",            # the connector (KafkaSourceProvider)
    "spark-token-provider-kafka-0-10_2.13", # KafkaConfigUpdater, needed by every Kafka query
    "kafka-clients",
    "commons-pool2",
)
_VERSIONED = re.compile(r"^(?P<name>.+?)-(?P<version>\d+\.\d[\w.\-]*)\.jar$")


def artifact(filename):
    """spark-sql-kafka-0-10_2.13-4.2.0.jar -> spark-sql-kafka-0-10_2.13 (None if it has no version)."""
    match = _VERSIONED.match(filename)
    return match.group("name") if match else None


def pyspark_jars():
    import os
    import pyspark
    return Path(os.path.dirname(pyspark.__file__)) / "jars"


def install(source, destination):
    """Copy every jar from source unless destination already holds that artifact (any version). Returns the copied names."""
    destination.mkdir(parents=True, exist_ok=True)
    present = {artifact(p.name) for p in destination.glob("*.jar")}
    copied = []
    for jar in sorted(Path(source).glob("*.jar")):
        name = artifact(jar.name)
        if name in present:
            continue
        shutil.copy2(jar, destination / jar.name)
        present.add(name)
        copied.append(jar.name)
    return copied


def problems(destination):
    """Human-readable list of what is wrong; empty when every required artifact is there exactly once."""
    found = {}
    for jar in Path(destination).glob("*.jar"):
        found.setdefault(artifact(jar.name), []).append(jar.name)
    issues = []
    for name in REQUIRED:
        jars = found.get(name, [])
        if not jars:
            issues.append(f"missing: {name}")
        elif len(jars) > 1:
            issues.append(f"present more than once: {', '.join(sorted(jars))}")
    return issues


def main(argv):
    if len(argv) >= 2 and argv[0] == "install":
        copied = install(argv[1], pyspark_jars())
        print(f"Installed {len(copied)} jar(s) into {pyspark_jars()}: {', '.join(copied) or 'none'}")
        return 0
    if argv and argv[0] == "check":
        destination = Path(argv[1]) if len(argv) > 1 else pyspark_jars()
        issues = problems(destination)
        for issue in issues:
            print(f"ERROR spark jars ({destination}): {issue}", file=sys.stderr)
        if not issues:
            print(f"Spark Kafka jars OK in {destination}: {', '.join(REQUIRED)}")
        return 1 if issues else 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
