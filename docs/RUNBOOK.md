# UPI Transaction Lakehouse Operational Runbook

This guide contains step-by-step procedures for operating, diagnosing, and repairing the UPI Lakehouse data pipeline in production.

---

## 1. How to Identify a Failed Run

### Symptoms & Alerts
When any task in the `upi_daily_lakehouse` DAG fails:
1. The Airflow UI marks the task red (`failed`) and the DAG run state as failed.
2. The `on_failure_callback` issues a structured `ESCALATION_ALERT` log entry:
   ```json
   {
     "ALERT_TYPE": "PIPELINE_TASK_FAILURE_ESCALATION",
     "dag_id": "upi_daily_lakehouse",
     "task_id": "dq_raw_checks",
     "run_id": "scheduled__2026-09-01T00:00:00+00:00",
     "logical_date": "2026-09-01 00:00:00+00:00",
     "severity": "CRITICAL"
   }
   ```

### Command-Line Check (Docker or Host)
Run the following command to check failed DAG runs:
```bash
docker compose exec airflow-scheduler airflow dags list-runs -d upi_daily_lakehouse --state failed
```
Or view the status of specific tasks:
```bash
docker compose exec airflow-scheduler airflow tasks states-for-dag-run upi_daily_lakehouse <RUN_ID>
```

---

## 2. How to Read Logs

### Via Airflow Web UI
1. Navigate to `http://localhost:8080` (credentials: `admin` / `admin`).
2. Open DAG **`upi_daily_lakehouse`** -> **Grid View**.
3. Click on the red square corresponding to the failed task.
4. On the right panel, select the **Logs** tab.

### Via Container Filesystem / CLI
Task execution logs are stored by DAG ID, task ID, and execution date:
```bash
docker compose exec airflow-scheduler ls -la /opt/airflow/logs/dag_id=upi_daily_lakehouse/
```
View the latest logs for a specific task:
```bash
docker compose exec airflow-scheduler tail -n 100 /opt/airflow/logs/dag_id=upi_daily_lakehouse/run_id=<RUN_ID>/task_id=<TASK_ID>/attempt=1.log
```

---

## 3. How to Clear and Rerun a Task

Because all tasks in this pipeline write with dynamic partition overwrite, **rerunning any task or date range is 100% IDEMPOTENT**. It will not produce duplicate rows or inconsistent data.

### Option A: Via Airflow Web UI
1. In the **Grid View**, click the failed task instance.
2. Click the **Clear Task** button (top right).
3. Confirm with `Clear`. The scheduler will immediately re-queue and execute the task.

### Option B: Via Command Line
To clear and rerun a task for a single execution date:
```bash
docker compose exec airflow-scheduler airflow tasks clear \
  upi_daily_lakehouse \
  --task-regex ".*" \
  --start-date 2026-09-01 \
  --end-date 2026-09-01 \
  --yes
```

---

## 4. How to Backfill a Date Range Safely

To backfill historical dates (e.g. from `2026-09-01` to `2026-09-10`):

```bash
docker compose exec airflow-scheduler airflow dags backfill \
  upi_daily_lakehouse \
  --start-date 2026-09-01 \
  --end-date 2026-09-10 \
  --reset-dagruns \
  --yes
```

### Why Backfilling is Safe & Idempotent:
1. **Dynamic Partition Overwrite (`spark.sql.sources.partitionOverwriteMode=dynamic`):**
   Spark writes directly into `s3://curated/<table_name>/dt=YYYY-MM-DD/`. Only the specific partition directory being processed is replaced. Existing partitions for other dates are untouched.
2. **Deterministic Extraction Windows:**
   The extract query filters by `created_at >= data_interval_start AND created_at < data_interval_end`. Rerunning for the same date window extracts the identical dataset.
3. **No S3 Deletion Races:**
   Parquet part files are written atomically, preventing readers from seeing partial partition states.

---

## 5. How to Handle Data Quality Failures & Freshness Breaches

### Scenario A: Raw Data Quality Breach (Nulls, Duplicates, Bad Amounts)
- **What Happened:** `dq_raw_checks` detected corrupt records in the raw extract.
- **Automated Mitigation:** The task isolated and routed the anomalous rows to `s3://quarantine/transactions/dt=YYYY-MM-DD/` with `quarantine_reason` and stopped downstream transforms.
- **Investigating Quarantine:**
  ```bash
  # Inspect quarantined records
  python -c "
  from src.utils.s3 import read_parquet_s3
  df = read_parquet_s3('quarantine', 'transactions/dt=2026-09-01/')
  print(df[['txn_id', 'quarantine_reason', 'quarantined_at']].head(20))
  "
  ```
- **Remediation:**
  1. If corrupt records originated from an upstream bug in OLTP, coordinate with database team to patch the rows.
  2. Once corrected in OLTP, clear the `extract_to_raw` task for that date to re-extract and re-validate.

### Scenario B: Data Freshness Breach
- **What Happened:** Records in partition `dt=YYYY-MM-DD` have timestamps outside the scheduled 24-hour interval (e.g. clock drift, late-arriving updates).
- **Investigation:** Check min and max timestamps in the raw partition:
  ```python
  from src.utils.s3 import read_parquet_s3
  import pandas as pd
  df = read_parquet_s3('raw', 'transactions/dt=2026-09-01/')
  print('Min:', df['created_at'].min(), 'Max:', df['created_at'].max())
  ```
- **Remediation:**
  - If late-arriving data belongs to a previous date, verify whether the preceding partition needs a backfill rerun.
  - If clock skew occurred in the OLTP database, reconcile server NTP configurations before triggering task rerun.
