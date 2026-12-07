FROM mcr.microsoft.com/devcontainers/python:1-3.12-bookworm

# Java 17 for PySpark; ODBC Driver 18 for pyodbc -> SQL Server
# The base image ships a Yarn apt source whose signing key has expired; we do not need Yarn, so drop it first.
RUN rm -f /etc/apt/sources.list.d/yarn.list \
 && (grep -rl yarnpkg /etc/apt/sources.list.d/ 2>/dev/null | xargs -r rm -f) \
 && apt-get update && export DEBIAN_FRONTEND=noninteractive \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl gnupg unixodbc-dev \
 && curl -sSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
 && echo "deb [arch=amd64,arm64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" > /etc/apt/sources.list.d/mssql-release.list \
 && apt-get update && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

# Python packages are baked into the image (system-wide), so they survive container re-creation and are on PATH for every user.
COPY requirements.txt requirements-dev.txt /tmp/pip-requirements/
RUN pip install --no-cache-dir -r /tmp/pip-requirements/requirements.txt -r /tmp/pip-requirements/requirements-dev.txt

# Files written under data/ by the dev user and by Airflow (a different user) must stay writable for both.
RUN echo "umask 000" >> /etc/bash.bashrc && echo "umask 000" > /etc/profile.d/umask.sh



# Spark Kafka connector: ONE mechanism. Maven resolves spark-sql-kafka-0-10_2.13 (must match Spark 4.2.0 and Scala 2.13) and
# its runtime dependencies (token provider, kafka-clients, commons-pool2, ...); scripts/spark_jars.py copies them into
# PySpark's own jars/ folder, which is on the classpath of every Spark job. There is no extra jar option for Spark and no
# separate download, so no jar is on the classpath twice. The check at the end FAILS THE IMAGE BUILD if a required jar is missing.
COPY scripts/spark_jars.py /tmp/spark_jars.py
RUN apt-get update \
 && apt-get install -y --no-install-recommends maven \
 && mkdir -p /tmp/kafka-connector /tmp/kafka-jars \
 && printf '%s\n' \
    '<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">' \
    '<modelVersion>4.0.0</modelVersion>' \
    '<groupId>local.capstone</groupId><artifactId>spark-kafka-dependencies</artifactId><version>1.0</version>' \
    '<dependencies><dependency><groupId>org.apache.spark</groupId><artifactId>spark-sql-kafka-0-10_2.13</artifactId><version>4.2.0</version></dependency></dependencies>' \
    '</project>' > /tmp/kafka-connector/pom.xml \
 && mvn -q -f /tmp/kafka-connector/pom.xml dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/tmp/kafka-jars \
 && python /tmp/spark_jars.py install /tmp/kafka-jars \
 && python /tmp/spark_jars.py check \
 && apt-get purge -y maven \
 && apt-get autoremove -y \
 && rm -rf /var/lib/apt/lists/* /tmp/kafka-connector /tmp/kafka-jars /tmp/spark_jars.py
