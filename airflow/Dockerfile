# Airflow for the capstone. Pipeline code (PySpark, Great Expectations, pyodbc, Kafka) runs from a separate
# virtualenv so it cannot conflict with Airflow's own pinned dependencies. Same Python (3.12) and requirements.txt as the dev container.
FROM apache/airflow:3.3.1-python3.12

USER root
RUN apt-get update && export DEBIAN_FRONTEND=noninteractive \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl gnupg unixodbc-dev \
 && curl -sSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
 && echo "deb [arch=amd64,arm64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" > /etc/apt/sources.list.d/mssql-release.list \
 && apt-get update && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /home/airflow/jobs-venv \
 && /home/airflow/jobs-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt

# No Spark Kafka connector here on purpose: no DAG reads Kafka through Spark (tests/unit/test_spark_kafka_image.py checks that).
# If one ever does, install the jars the way .devcontainer/Dockerfile does (scripts/spark_jars.py) and check them in the build.
