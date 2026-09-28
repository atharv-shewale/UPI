import os
import sys
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator

# Ensure project root is in PYTHONPATH
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

def pipeline_failure_callback(context):
    """
    On-failure callback logging a structured escalation message with DAG ID, task ID,
    run ID, and logical date.
    """
    from src.utils.logger import get_logger
    logger = get_logger("dag_upi_daily_lakehouse")

    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown_dag"
    ti = context.get("task_instance")
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    logical_date = str(context.get("logical_date", "unknown_date"))
    exception = context.get("exception", "No exception message provided")

    escalation_message = {
        "ALERT_TYPE": "PIPELINE_TASK_FAILURE_ESCALATION",
        "dag_id": dag_id,
        "task_id": task_id,
        "run_id": run_id,
        "logical_date": logical_date,
        "exception": str(exception),
        "severity": "CRITICAL",
        "action_required": f"Inspect runbook at docs/RUNBOOK.md and check logs for task '{task_id}' in run '{run_id}'",
    }
    logger.error(f"ESCALATION_ALERT: {escalation_message}")

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
    "on_failure_callback": pipeline_failure_callback,
}

def _task_extract_to_raw(**context):
    from src.extract import extract_to_raw
    from src.utils.logger import get_logger
    logger = get_logger("dag_upi_daily_lakehouse")

    dt = context["ds"]
    data_interval_start = context["data_interval_start"].isoformat()
    data_interval_end = context["data_interval_end"].isoformat()
    logger.info(f"Running extract_to_raw for dt={dt} [{data_interval_start} -> {data_interval_end}]")
    return extract_to_raw(dt, start_time=data_interval_start, end_time=data_interval_end)

def _task_dq_raw_checks(**context):
    from src.dq_raw import run_dq_raw_checks
    from src.utils.logger import get_logger
    logger = get_logger("dag_upi_daily_lakehouse")

    dt = context["ds"]
    data_interval_start = context["data_interval_start"].isoformat()
    data_interval_end = context["data_interval_end"].isoformat()
    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    run_id = context["run_id"]
    logger.info(f"Running dq_raw_checks for dt={dt}")
    return run_dq_raw_checks(
        dt=dt,
        start_time=data_interval_start,
        end_time=data_interval_end,
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
    )

def _task_transform_curated(**context):
    from src.transform_curated import build_curated_lakehouse
    from src.utils.logger import get_logger
    logger = get_logger("dag_upi_daily_lakehouse")

    dt = context["ds"]
    logger.info(f"Running transform_curated (PySpark) for dt={dt}")
    return build_curated_lakehouse(dt=dt)

def _task_dq_curated_checks(**context):
    from src.dq_curated import run_dq_curated_checks
    from src.utils.logger import get_logger
    logger = get_logger("dag_upi_daily_lakehouse")

    dt = context["ds"]
    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    run_id = context["run_id"]
    logger.info(f"Running dq_curated_checks for dt={dt}")
    return run_dq_curated_checks(
        dt=dt,
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
    )

def _task_publish_views(**context):
    from src.publish_views import publish_views
    from src.utils.logger import get_logger
    logger = get_logger("dag_upi_daily_lakehouse")

    dt = context["ds"]
    logger.info(f"Running publish_views for dt={dt}")
    return publish_views(dt=dt)

with DAG(
    dag_id="upi_daily_lakehouse",
    default_args=default_args,
    description="Batch pipeline extracting UPI OLTP transactions to date-partitioned MinIO Parquet Lakehouse",
    schedule="@daily",
    start_date=datetime(2026, 9, 1, tzinfo=timezone.utc),
    catchup=True,
    max_active_runs=1,
    tags=["lakehouse", "upi", "fintech", "parquet", "spark"],
) as dag:

    t1_extract = PythonOperator(
        task_id="extract_to_raw",
        python_callable=_task_extract_to_raw,
    )

    t2_dq_raw = PythonOperator(
        task_id="dq_raw_checks",
        python_callable=_task_dq_raw_checks,
    )

    t3_transform_curated = PythonOperator(
        task_id="transform_curated",
        python_callable=_task_transform_curated,
    )

    t4_dq_curated = PythonOperator(
        task_id="dq_curated_checks",
        python_callable=_task_dq_curated_checks,
    )

    t5_publish_views = PythonOperator(
        task_id="publish_views",
        python_callable=_task_publish_views,
    )

    # Linear dependency chain
    t1_extract >> t2_dq_raw >> t3_transform_curated >> t4_dq_curated >> t5_publish_views
