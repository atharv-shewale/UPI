# UPI Transaction Lakehouse

A local, Docker-based example of a batch analytics pipeline for synthetic UPI
transactions. It ingests data from PostgreSQL, stores raw and curated Parquet
data in MinIO, applies data-quality checks and PII transformations, and exposes
the curated data through Trino.

> **Scope:** This project is an educational/demo pipeline using generated data.
> It is not connected to UPI or NPCI and is not intended for production
> processing of real payment or personal data.

## Architecture

```mermaid
flowchart LR
    PG[(PostgreSQL<br/>OLTP)] -->|daily extract| AF[Airflow DAG]
    AF --> RAW[(MinIO<br/>raw Parquet)]
    RAW --> DQ[Raw data-quality checks]
    DQ -->|invalid records| Q[(MinIO<br/>quarantine)]
    DQ --> SPARK[PySpark transforms]
    SPARK --> CURATED[(MinIO<br/>curated Parquet)]
    CURATED --> CDQ[Curated checks and PII validation]
    CDQ --> TRINO[Trino]
    TRINO --> ANALYST[SQL queries / BI clients]
```

The pipeline is orchestrated by Airflow and writes date-partitioned data
(`dt=YYYY-MM-DD`). Curated transforms mask phone numbers and hash UPI IDs; raw
data and OLTP tables contain unmasked synthetic values. Rerunning a date is
designed to be idempotent.

## Stack

| Component | Purpose | Local endpoint |
|---|---|---|
| PostgreSQL 15 | Synthetic OLTP source and Airflow metadata | `localhost:5432` (OLTP), `localhost:5433` (Airflow DB) |
| Airflow 2.9 | Pipeline scheduling and monitoring | <http://localhost:8080> |
| MinIO | S3-compatible raw, curated, and quarantine storage | <http://localhost:9000> (API), <http://localhost:9001> (console) |
| Trino | SQL queries over the lakehouse | `localhost:8081` |
| Metabase (optional) | BI client; configure a Trino connection separately | <http://localhost:3000> |

The stack is intended for local development. Docker Compose resource limits and
Spark local mode keep it suitable for a machine with approximately 8 GB of
available memory.

## Prerequisites

- Docker Desktop with Docker Compose v2
- Python 3.11+ on the host (for generating an Airflow Fernet key)
- Approximately 8 GB of available memory

## Quick start

### 1. Configure local credentials

Create a local environment file. `.env` is ignored by Git:

```powershell
Copy-Item .env.example .env
```

Generate a Fernet key:

```powershell
python -c "import base64,secrets;print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
```

Open `.env` and set `AIRFLOW_FERNET_KEY` to the generated value and
`AIRFLOW_ADMIN_PASSWORD` to a strong local password. The Compose file requires
both values before startup. The other sample service credentials in `.env`
are for local development only; change them before exposing services beyond
your machine.

### 2. Start the services

```powershell
docker compose up -d --build
docker compose ps
```

Open Airflow at <http://localhost:8080> and sign in with username `admin` and
the `AIRFLOW_ADMIN_PASSWORD` from `.env`. MinIO's local development credentials
are set by `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` in `.env`.

### 3. Generate synthetic source data

The default `.env.example` seeder settings create 50,000 users, 500 merchants,
and 500,000 transactions across 30 days. Adjust `SEED_*` values in `.env` if
you want a smaller local run.

```powershell
docker compose exec airflow-scheduler python src/seeder.py
```

### 4. Run the pipeline

Unpause and trigger the `upi_daily_lakehouse` DAG from the Airflow UI, or run:

```powershell
docker compose exec airflow-scheduler airflow dags unpause upi_daily_lakehouse
docker compose exec airflow-scheduler airflow dags trigger upi_daily_lakehouse
```

The DAG extracts the selected daily window, checks raw data, transforms and
partitions curated data, validates curated output, and publishes query views.
Inspect task status and logs in the Airflow UI.

### 5. Run tests and the benchmark

```powershell
docker compose exec airflow-scheduler pytest tests/ -v
docker compose exec airflow-scheduler python benchmarks/partition_pruning.py
```

## Useful commands

```powershell
# Start or inspect services
docker compose up -d
docker compose ps
docker compose logs -f airflow-scheduler

# Run code quality checks
docker compose exec airflow-scheduler ruff check .

# Run a three-day example backfill (dates are defined in the Makefile)
docker compose exec airflow-scheduler airflow dags backfill `
  upi_daily_lakehouse --start-date 2026-09-01 --end-date 2026-09-03 `
  --reset-dagruns --yes

# Stop containers and remove named volumes (this deletes local stack data)
docker compose down -v
```

The repository also provides `make` targets for common operations: `up`,
`down`, `seed`, `run-dag`, `backfill`, `test`, `bench`, and `lint`. On Windows,
use the equivalent `docker compose` commands above if `make` is unavailable.

To start the optional Metabase service:

```powershell
docker compose --profile dashboard up -d
```

## Repository layout

```text
dags/                 Airflow DAG definition
src/                  Extraction, data-quality, transforms, and utilities
sql/                  Example analyst queries
tests/                Pipeline and transformation tests
benchmarks/            Partition-pruning benchmark and results
docker/                Container images, OLTP schema, and Trino configuration
docs/                  Data dictionary and operations runbook
docker-compose.yml     Local service stack
.env.example           Environment variable template (copy to ignored .env)
```

## Data and privacy

The OLTP schema contains synthetic user names, phone numbers, and UPI IDs.
These fields are present in raw source/snapshot data. In the curated
transaction layer, phone numbers are masked and UPI IDs are SHA-256 hashed;
the user's full name is excluded. See the [data dictionary](docs/DATA_DICTIONARY.md)
for schemas and the [runbook](docs/RUNBOOK.md) for troubleshooting and
backfill procedures. This demo's transformations are not a certification of
regulatory compliance.

## Limitations

- Spark runs locally in the Airflow container; this is not a distributed Spark
  cluster.
- Trino uses a file-based metastore rather than a standalone Hive Metastore.
- Input data is generated in batches; there is no Kafka or CDC ingestion.
- Metabase is an optional service and requires a Trino connection to be
  configured in the BI client.
