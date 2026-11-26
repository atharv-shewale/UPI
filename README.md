# UPI Transaction Lakehouse Pipeline

An enterprise-grade, lean fintech data lakehouse platform simulating a high-throughput Unified Payments Interface (UPI) data pipeline.

```mermaid
flowchart LR
    subgraph OLTP ["OLTP Source (PostgreSQL 15)"]
        Users[users]
        Merchants[merchants]
        Txns[transactions]
    end

    subgraph Orchestration ["Orchestration (Airflow 2.9 LocalExecutor)"]
        T1[1. extract_to_raw] --> T2[2. dq_raw_checks]
        T2 -->|Pass| T3[3. transform_curated<br/>PySpark 3.5]
        T2 -.->|Fail: Bad Rows| QuarantineBucket[(s3://quarantine)]
        T3 --> T4[4. dq_curated_checks]
        T4 --> T5[5. publish_views]
    end

    subgraph Lakehouse ["Lakehouse Storage (MinIO S3 / Parquet)"]
        RawBucket[(s3://raw<br/>dt=YYYY-MM-DD)]
        CuratedBucket[(s3://curated<br/>dt=YYYY-MM-DD)]
    end

    subgraph OLAP ["OLAP & Analytics Layer"]
        Trino[Trino / DuckDB Engine]
        Views[Analyst Views & Dashboards]
    end

    OLTP -->|Batch Extract Window| T1
    T1 -->|Write Parquet| RawBucket
    RawBucket --> T2
    RawBucket --> T3
    T3 -->|Dynamic Partition Overwrite| CuratedBucket
    CuratedBucket --> T4
    CuratedBucket --> Trino
    Trino --> Views
```

---

## 1. Project Overview & OLTP vs. OLAP

In fintech payment networks like UPI (NPCI), transaction processing and analytical reporting have opposing architectural requirements:
- **OLTP (Online Transaction Processing - PostgreSQL):**
  - **Purpose:** Fast, ACID-compliant, low-latency row lookups and single-transaction writes (e.g., verifying UPI pin, updating merchant balance, recording payment state).
  - **Schema:** Normalized 3NF tables with tight foreign keys and B-Tree indexes on `txn_id`, `user_id`, and `created_at`.
  - **Why not query analytics directly on OLTP?** High-volume analytical scans (e.g. calculating rolling 7-day spend across 500,000 transactions) lock buffer pools and degrade critical payment processing SLAs.
- **OLAP / Lakehouse (Parquet on MinIO + Trino / DuckDB):**
  - **Purpose:** Complex aggregations, window functions, trend analysis, fraud detection, and merchant reconciliation across millions of historical events.
  - **Schema:** Columnar, denormalized date-partitioned Parquet files with PII sanitization.
  - **Advantage:** Columnar compression, partition pruning (skipping 95%+ of data), and vectorized vectorized query execution.

---

## 2. Key Architectural Decisions

### A. Partitioning by `dt=YYYY-MM-DD`
UPI transaction volume naturally follows calendar days for daily settlement cycles. Partitioning by `dt`:
- Enables **Partition Pruning**: Queries for a specific settlement date scan only the relevant directory instead of scanning all historical data.
- Restricts I/O and memory overhead during backfills and daily runs.

### B. Idempotent Dynamic Partition Overwrite
- Configured in Spark via `spark.sql.sources.partitionOverwriteMode=dynamic`.
- When reprocessing date `2026-09-01`, Spark overwrites **only** the `dt=2026-09-01` partition without touching adjacent dates. Reruns produce deterministic results with zero duplicates.

### C. Columnar Storage (Parquet + Snappy)
- Row-based formats (CSV, JSON) require reading every column to compute an aggregation.
- Parquet reads only the requested columns (e.g., `amount`, `status`) and uses dictionary and bit-packing compression, reducing storage footprint by ~75% and network I/O dramatically.

### D. Cost & Hardware Efficiency
- **Memory Footprint:** Tuned to run on modest machines (8 GB RAM). Spark shuffles are limited to 4 partitions, Trino heap capped at 1GB, and Postgres/MinIO capped at 256MB–384MB.
- **S3 Egress Savings:** Demonstrated via partition pruning benchmarks showing **90%+ reduction in scanned bytes**.

---

## 3. PII & Data Privacy Enforcement

To comply with data privacy regulations (e.g. DPDP Act, GDPR), no raw Personally Identifiable Information enters the curated analytical layer:
1. **Name:** User's full name is dropped completely during the curated transform stage.
2. **Phone Number:** Masked using standard financial format: `+91-XXXXX-12345` (retaining country prefix and last 4 digits for customer service verification).
3. **UPI ID (VPA):** Irreversibly hashed using SHA-256 (`sha2(col("upi_id"), 256)`). Analysts can perform pseudonymized user journey analysis without exposing user bank handles.

---

## 4. Quick Start Guide

### Prerequisites
- Docker & Docker Compose (v2.x)
- Python 3.11+
- RAM: Minimum 8 GB available

### Quick Start

```bash
# 1. Create local configuration (only needed once)
cp .env.example .env
# Generate a Fernet key and set it, along with a strong Airflow admin password, in .env:
python -c "import base64,secrets;print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"

# 2. Bring up the stack
docker compose up -d

# 3. Seed the OLTP database (50k users, 500 merchants, 500k txns)
docker compose exec airflow-scheduler python src/seeder.py

# 4. Trigger and run the Airflow DAG
docker compose exec airflow-scheduler airflow dags trigger upi_daily_lakehouse

# 5. Execute the test suite
docker compose exec airflow-scheduler pytest tests/ -v

# 6. Run the partition pruning benchmark
docker compose exec airflow-scheduler python benchmarks/partition_pruning.py
```

### Windows PowerShell Equivalents
If running natively or using PowerShell commands:
```powershell
# Before starting for the first time, copy .env.example to .env, generate a
# Fernet key with the Python command above, and set it plus a strong admin
# password in .env.
.\scripts\run.ps1 up
.\scripts\run.ps1 seed
.\scripts\run.ps1 run-dag
.\scripts\run.ps1 test
.\scripts\run.ps1 bench
```

---

## 5. Repository Structure

```
├── dags/
│   └── upi_daily_lakehouse.py       # Airflow DAG definition & task pipeline
├── src/
│   ├── seeder.py                    # Synthetic OLTP data generator (Faker)
│   ├── extract.py                   # Windowed extract from Postgres to raw S3
│   ├── dq_raw.py                    # Raw DQ gates & quarantine router
│   ├── transform_curated.py         # PySpark curated transforms & window funcs
│   ├── dq_curated.py                # Curated reconciliation & PII validator
│   ├── publish_views.py             # Trino & DuckDB OLAP view publisher
│   └── utils/                       # DB, S3, Spark, and structured logger utils
├── sql/                             # Example analyst SQL queries
│   ├── query1_daily_kpis.sql
│   ├── query2_top_merchants.sql
│   ├── query3_user_spend_patterns.sql
│   └── query4_merchant_failure_rates.sql
├── benchmarks/
│   ├── partition_pruning.py         # Benchmark comparing full scan vs pruned
│   └── results.md                   # Generated performance metrics table
├── tests/                           # Complete pytest suite
│   ├── test_dag_integrity.py
│   ├── test_dq_raw.py
│   ├── test_curated_transforms.py
│   ├── test_idempotency.py
│   ├── test_fault_injection.py
│   ├── test_backfill.py
│   └── test_pii.py
├── docker/
│   ├── Dockerfile.airflow           # Custom Airflow + Java 17 + Spark + S3A JARs
│   ├── init-oltp.sql                # OLTP schema DDL & indexes
│   └── trino/                       # Trino coordinator & Hive S3 catalog config
├── docs/
│   ├── DATA_DICTIONARY.md           # Schema definitions and data types
│   └── RUNBOOK.md                   # Ops runbook, backfilling & failure recovery
├── docker-compose.yml               # Multi-service lean container stack
├── Makefile                         # Unified execution targets
└── requirements.txt                 # Pinned dependencies
```

---

## 6. Known Limitations
1. **Spark Execution Mode:** Runs in PySpark `local[*]` mode within the Airflow container rather than a distributed multi-node Spark standalone cluster to conserve host memory on an 8GB laptop.
2. **Metadata DB:** Hive connector uses Trino's file-based metastore instead of a full standalone Apache Hive Metastore service.
3. **Synthetic Latency:** Transactions in the synthetic generator are simulated across a fixed 30-day window rather than real-time event streaming via Kafka/Debezium CDC.
#   U P I  
 