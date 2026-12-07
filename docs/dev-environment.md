# Development environment

Everything runs in Docker on your own machine. **Nothing is installed on your computer** except Docker Desktop, VS Code
and Git. The same `.devcontainer/` and `docker-compose.yml` also work in GitHub Codespaces (optional), so all team members
get identical versions.

## What is in the stack

| Part | Version | Where |
|---|---|---|
| Python | 3.12 | `dev` container (and the Airflow job virtualenv) |
| Java | 17 | `dev` container (and Airflow image), used by Spark |
| PySpark | 4.2.0 (local mode, no Spark cluster) | `dev` container |
| Great Expectations | 1.24+ | `dev` container |
| Parquet | `pyarrow` + Spark's built-in writer; folder `LAKE_ROOT` = `./data/lake` (git-ignored) | shared by `dev` and `airflow` |
| Kafka | 4.1.0, KRaft, single broker, 7-day retention | `kafka:9092` (inside Docker only) |
| SQL Server | 2025 Developer (Linux container) | `sqlserver:1433` inside Docker; `localhost,1433` from SSMS |
| Airflow | 3.3.1, standalone mode, no login (dev only) | http://localhost:8080 |
| Grafana | 11.3.0, SQL Server datasource pre-configured | http://localhost:3000 (`admin` / `admin`) |

## Files to put in the project folder

```
.devcontainer/devcontainer.json
.devcontainer/Dockerfile
airflow/Dockerfile
src/airflow/dags/capstone_healthcheck.py
grafana/provisioning/datasources/sqlserver.yml
scripts/_common.py  init_db.py  create_topics.py  smoke_test.py  check-clean-build.ps1
docker-compose.yml
docker-compose.test.yml
.env.test
requirements.txt
requirements-dev.txt
.env.example
.dockerignore
docs/dev-environment.md
```

The repository `.gitignore` already covers `.env`, `data/`, `__pycache__/` and `.ipynb_checkpoints/`. (`.env.test` has no secrets and is committed.)

## Start (Windows + Docker Desktop)

1. Install Docker Desktop (WSL 2 backend), the VS Code **Dev Containers** extension and Git. Give Docker 8 GB RAM or more
   (`%UserProfile%\.wslconfig`: `[wsl2]` / `memory=10GB` / `processors=4`, then `wsl --shutdown`).
2. Open the project folder in VS Code (the folder that directly contains `.devcontainer`), press F1 and run
   **Dev Containers: Reopen in Container**. The first build takes several minutes (images, Java, ODBC driver, packages).
   The Python packages are installed in the image itself. A one-shot `init` service then creates `data/`, the `iot_capstone` database, the Grafana login and the Kafka topics, so nothing needs to be run by hand.
3. In the VS Code terminal run `python scripts/smoke_test.py`. The four checks (Kafka, SQL Server, Parquet, PySpark)
   should say OK. They are read-only: nothing is written to the live database, topics or `data/`.
4. Open http://localhost:8080 (Airflow) and http://localhost:3000 (Grafana) and trigger the `capstone_healthcheck` DAG once.

If **Reopen in Container** fails on Windows (Docker build-permission error), start the stack from PowerShell instead and attach: `docker compose up -d`, then F1 -> **Dev Containers: Attach to Running Container...** -> `capstone-dev`, then open `/workspaces/capstone`. Plain Docker, without VS Code: `docker compose up -d` starts the same stack and the `init` service prepares it. Check with `docker compose ps`; the `init` container shows *Exited (0)* when done. All services restart by themselves after a Docker Desktop restart.

## Start (GitHub Codespaces, optional)

Repo page -> **Code** -> **Codespaces** -> **Create codespace**, pick 4-core/16 GB (8-core for heavy streaming tests), then
run steps 3 and 4 above. Stop the codespace when you are not using it: free core-hours are limited, and an idle codespace
stops running streaming jobs. Do long soak tests and the final demo locally.

## Container and image names

Containers are named `capstone-dev`, `capstone-kafka`, `capstone-sqlserver`, `capstone-airflow`, `capstone-grafana` and
`capstone-init` (no `-1` suffix); the built images are `capstone-dev` and `capstone-airflow`. The prefix comes from
`STACK_NAME` (default `capstone`). Your data volumes keep their names, so nothing is lost on the first
`docker compose up -d` after this change: Docker re-creates the containers under the new names. Remove the old images with
`docker image rm capstone_container-dev capstone_container-airflow`.

## Check the whole setup without touching live data

`scripts/check-clean-build.ps1` builds a throw-away copy of the stack, runs all checks, and deletes it again:

```powershell
.\scripts\check-clean-build.ps1               # build, check, delete (uses cached images)
.\scripts\check-clean-build.ps1 -NoCache      # rebuild every image from scratch (slow, true clean-room check)
.\scripts\check-clean-build.ps1 -KeepRunning  # keep it running for manual checks
```

The test copy is fully separate from the live stack:

| | Live stack | Check stack |
|---|---|---|
| Containers | `capstone-*` | `capstone-test-*` |
| Volumes (Kafka, SQL Server, Airflow, Grafana) | `<folder name>_*` | `capstone-test_*`, deleted at the end |
| Database | `iot_capstone` | `iot_capstone_test` |
| Parquet | `data/` | memory-only folder inside the containers |
| Ports | 8080, 3000, 1433 | 8090, 3010, 1533 |

The write tests (a Kafka produce/consume on a temporary topic, a SQL Server temp-table write) run only in the check stack, and
`smoke_test.py` refuses to run them against any database whose name does not end in `_test`. Running both stacks at once needs
about 12 GB of Docker memory; otherwise stop the live one first with `docker compose stop` (data is kept).

## Using each part

- **SQL Server:** login `sa`, password from `.env` (default `Capstone_Dev_2026`). From inside the container the server is
  `sqlserver`. From your own SSMS (only a client, not an install of SQL Server) use `localhost,1433` and tick *Trust server certificate*. The VS Code SQL (mssql) extension works too.
- **Parquet:** write under `LAKE_ROOT` (`data/lake`). Layout: `raw/`, `clean/`, `late/` (late events, corrected by
  `gold_backfill`), `dlq/`, each in a `sensor_events` folder, plus `_checkpoints/`. The path is the same in every container.
- **Spark reading Kafka:** the connector and its runtime jars (Scala 2.13, Spark 4.2.0) are copied into PySpark's own `jars/` folder
  when the image is built, by one Maven step; the build fails if one is missing. There is no `--jars` setting and no download at
  run time. The streaming job checks the classes again at start-up (error `E-CFG-006` means: rebuild the images).
- **Airflow:** put DAGs in `src/airflow/dags/`. Run pipeline code with `/home/airflow/jobs-venv/bin/python`, as the example DAG does.
- **Everything else** (Kafka, Spark jobs, Great Expectations) runs inside the dev container terminal. Kafka is not
  reachable from your host because it advertises `kafka:9092`.

## Open the web interfaces

| What | Address | Login |
|---|---|---|
| Airflow | http://localhost:8080 | none (dev only) |
| Grafana | http://localhost:3000 | `admin` / `admin` |
| SQL Server (SSMS) | `localhost,1433` | `sa` / `Capstone_Dev_2026`, tick *Trust server certificate* |

Inside Docker, containers use service names instead (`airflow:8080`, `grafana:3000`, `sqlserver:1433`, `kafka:9092`).

## Reset and cleanup

- Stop: close VS Code or run **Dev Containers: Reopen Folder Locally**. Data survives in Docker volumes.
- Wipe all data (Kafka, SQL Server, Airflow, Grafana): `docker compose -p <project> down -v` from a host terminal.
- Existing Hadoop/Kafka/Airflow containers are unaffected: this stack has its own project name, network and volumes and
  publishes only the host ports 8080 (Airflow), 3000 (Grafana) and 1433 (SQL Server). If another container already uses one, set `AIRFLOW_PORT`, `GRAFANA_PORT` or `SQLSERVER_PORT` in `.env` (see `.env.example`).

## Changing Python packages

Edit `requirements.txt` (pipeline libraries, also used by Airflow) or `requirements-dev.txt` (Jupyter, pytest), then rebuild:
**Dev Containers: Rebuild Container**, or `docker compose build dev airflow` followed by `docker compose up -d`.
Do not `pip install` by hand for anything the team needs, because it is lost when the container is re-created.

## Credentials

Everything in `docker-compose.yml` is a dev default. Copy `.env.example` to `.env` to override. Do not put real secrets
in the repo. Airflow runs without a login in this setup; never expose it outside your machine.

## Troubleshooting

- **A page does not open or `docker compose up` says a port is already allocated:** another container or program uses that host port. Run `docker ps` to see which, stop it, or set another port in `.env` (for example `AIRFLOW_PORT=8081`) and run `docker compose up -d` again. Airflow needs a couple of minutes after a start.
- **VS Code asks to "add configuration to workspace":** the folder you opened has no `.devcontainer/devcontainer.json`.
  Open the folder that directly contains it.
- **SQL Server restarts or init fails:** it needs about 2 GB of RAM. Raise Docker's memory or use a bigger machine type.
  If the `2025-latest` image cannot be pulled, set `image: mcr.microsoft.com/mssql/server:2022-latest` in `docker-compose.yml`.
- **`pyodbc` driver not found:** the name must be exactly `ODBC Driver 18 for SQL Server`.
- **Airflow or Spark says permission denied under `data/`:** the dev container, Airflow and `root` are different Linux users, and a folder created by one with default permissions blocks the others. Never run project commands as root (use `docker compose exec -u vscode ...`). Fix existing folders once with `docker compose exec -u root dev chmod -R a+rwX /workspaces/capstone/data`. The dev shells and the DAG commands already use `umask 000` so new files stay writable.
- **Airflow is slow to start:** the first build and start take a few minutes; it needs about 2 GB RAM.
