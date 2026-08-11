# Apache Airflow Tutorial

This repository is a hands-on Apache Airflow learning project. It contains small, focused DAGs that demonstrate how to define tasks, model dependencies, exchange data, run work in parallel, branch conditionally, configure schedules, orchestrate other DAGs, and begin working with Airflow assets.

The project is configured for local development with **Apache Airflow 3.3.0**, the **CeleryExecutor**, **Redis** as the Celery broker, and **PostgreSQL** for Airflow metadata and task results.

> This is a tutorial and experimentation repository, not a production deployment. The sample tasks print messages or transform in-memory example data; they do not connect to external source systems.

## What this project demonstrates

| Area | DAG file(s) | What it shows |
| --- | --- | --- |
| First DAG and dependencies | `1_first_dag.py` | A simple three-task linear pipeline using the TaskFlow API. |
| DAG evolution | `2_dag_versioning.py` | Extending a pipeline with a fourth task. |
| TaskFlow and classic operators | `3_operators.py` | `@task.python`, `@task.bash`, and the classic `BashOperator` in one DAG. |
| Automatic XCom handling | `4_XCOMs_auto.py` | Passing task return values directly between TaskFlow tasks. The example extracts a list, doubles its values, then sums them. |
| Manual XCom handling | `5_XCOMs_kwargs.py` | Using the task instance (`ti`) to explicitly push and pull XComs by key. |
| Parallel processing | `6_parallel_dag.py` | Extracting three example datasets, transforming each branch concurrently, then combining them in a load task. |
| Conditional branching | `7_branches.py` | A `@task.branch` decision chooses between `load_task` and `no_load_task` based on `weekend_flag`. |
| Preset scheduling | `8_schedule_presets.py` | A daily DAG using the `@daily` schedule preset and catchup. |
| Cron scheduling | `9_schedule_cron.py` | A weekday schedule at 16:00 UTC using `CronTimetable`. |
| Fixed-interval scheduling | `10_schedule_delta.py` | A one-day trigger interval using `DeltaTriggerTimetable`. |
| Incremental loads | `11_incremental_load.py` | Accessing `data_interval_start` and `data_interval_end` to fetch and process a daily time window. |
| Event-based dates | `12_special_eventsDate.py` | Running only for an explicit list of UTC event dates with `EventTimetable`. |
| Assets | `13_assets.py`, `14_assets_dependent.py` | An initial asset-producer/consumer example that writes extract and processed-data markers. |
| DAG orchestration | `dag_orchestrate_*.py` | A parent DAG sequentially triggers two child DAGs and waits for each one to finish. |

## Repository layout

```text
.
├── dags/                     # Tutorial DAG definitions loaded by Airflow
│   ├── 1_first_dag.py
│   ├── ...
│   ├── 14_assets_dependent.py
│   └── dag_orchestrate_*.py
├── config/                   # Mounted Airflow configuration directory
├── logs/                     # Local task logs (generated at runtime)
├── plugins/                  # Place custom Airflow plugins here
├── docker-compose.yaml        # Local multi-container Airflow environment
├── pyproject.toml            # Python project metadata and dependencies
├── uv.lock                   # Locked Python dependency graph
└── .env                      # Local runtime settings; do not commit secrets
```

## Architecture

```text
Browser :8080
     │
     ▼
Airflow API server ───── PostgreSQL :5432
     │                        ▲
     ├── Scheduler             │
     ├── DAG processor         │ metadata / Celery results
     ├── Triggerer             │
     └── Celery worker ── Redis :6379

All Airflow services mount: dags/, logs/, config/, and plugins/
```

The compose configuration uses the official `apache/airflow:3.3.0` image. DAGs, logs, configuration, and plugins are bind-mounted into the Airflow containers, so edits made locally are available to the running environment.

## Prerequisites

- Docker Desktop with Docker Compose enabled
- At least 4 GB of memory available to Docker (as checked by the bundled initialization service)
- Optional for local Python development: Python 3.12+ and [uv](https://docs.astral.sh/uv/)

## Run locally

1. Create a `.env` file in the repository root if one is not already present. It must contain a valid Fernet key:

   ```env
   FERNET_KEY=replace-with-a-generated-fernet-key
   ```

   Generate one with:

   ```powershell
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```

   On Linux, also add `AIRFLOW_UID=$(id -u)` to avoid root-owned files. On Windows and macOS, the default container UID is normally sufficient for a tutorial setup.

2. Initialize Airflow and its metadata database:

   ```powershell
   docker compose up airflow-init
   ```

3. Start the Airflow services:

   ```powershell
   docker compose up -d
   ```

4. Open [http://localhost:8080](http://localhost:8080) and sign in with the default development credentials:

   ```text
   Username: airflow
   Password: airflow
   ```

5. Unpause a DAG in the UI and trigger it manually, or wait for its configured schedule. Use the **Graph** view to inspect task dependencies and the task log view to see the tutorial output.

To stop the environment while retaining the database volume:

```powershell
docker compose down
```

To also remove the local Airflow database volume:

```powershell
docker compose down --volumes
```

## Optional local Python environment

The project includes `pyproject.toml` and `uv.lock` for a reproducible local Python environment:

```powershell
uv sync
```

The Docker Compose stack is the recommended way to run the DAGs, because it includes all Airflow services required by `CeleryExecutor`.

## Learning notes

- **TaskFlow dependencies:** Calling a decorated task returns an XCom-backed value. Passing that value into another task creates both the data dependency and the task ordering.
- **Manual XComs:** The manual example uses `ti.xcom_push()` and `ti.xcom_pull()`. This is useful when explicit keys are needed, though TaskFlow return values are usually simpler.
- **Parallelism:** The parallel example fans out after extraction, then fans back in to one load step.
- **Branching:** Non-selected downstream branch tasks are marked as skipped by Airflow. Change `weekend_flag` to `True` in `7_branches.py` to exercise the no-load branch.
- **Scheduling:** The scheduling tutorials use dates in January 2023 with `catchup=True`. They are examples for exploring historical DAG runs; for a new ongoing pipeline, choose a current `start_date`, an appropriate schedule, and a deliberate catchup policy.
- **Orchestration:** `orchestrate_parent_dag` uses `TriggerDagRunOperator` with `wait_for_completion=True`, so the second child DAG starts only after the first child DAG completes.

## Current implementation notes

This README describes the repository as it currently stands. A few files are intentionally early learning experiments and should be refined before treating them as production-ready:

- `6_parallel_dag.py` and `7_branches.py` use the same DAG ID, `parallel_dag`. Airflow requires unique DAG IDs, so only one of these should retain that ID; rename the branching DAG (for example, to `branching_dag`) before enabling both.
- `13_assets.py` and `14_assets_dependent.py` are a work-in-progress asset example. The consumer imports a module whose filename starts with a digit (`13_assets`), which is not a valid Python import syntax. Rename the files to valid module names (for example, `assets.py` and `assets_dependent.py`) and update the import before using this pair.
- The asset URIs currently omit a leading slash (`opt/airflow/...`). If these are intended as container file paths, use `/opt/airflow/...` consistently. Consider using an external durable storage location for real data assets.
- `main.py` is only a minimal Python entry point and is separate from the Airflow DAGs.
- The provided Docker Compose file exposes PostgreSQL on port `5432` for local inspection. Do not expose development credentials or this service publicly.

## License

No project-specific license has been added yet. Add a `LICENSE` file before publishing if you want to define how others may use this repository.
