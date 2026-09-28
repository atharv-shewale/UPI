import argparse
import os
import sys
from typing import Any, Dict, List
import pandas as pd
from src.utils.logger import get_logger
from src.utils.s3 import read_parquet_s3

logger = get_logger("dq_curated")

class CuratedDataQualityError(Exception):
    pass

def run_dq_curated_checks(
    dt: str,
    dag_id: str = "upi_daily_lakehouse",
    task_id: str = "dq_curated_checks",
    run_id: str = "manual_execution",
) -> Dict[str, Any]:
    """
    Validates curated fact layer:
    1. Row-count reconciliation between raw and curated fact_transactions.
    2. Null checks on required fact columns.
    3. Partition isolation: verifies partition contains only its own dt.
    4. PII guarantee: confirms names dropped, phone masked, UPI ID hashed.
    """
    raw_bucket = os.getenv("S3_BUCKET_RAW", "raw")
    curated_bucket = os.getenv("S3_BUCKET_CURATED", "curated")

    logger.info(f"Starting curated DQ checks for partition dt={dt}...")

    # 1. Read raw transactions for dt
    df_raw = read_parquet_s3(raw_bucket, f"transactions/dt={dt}/")
    raw_count = len(df_raw)

    # 2. Read curated fact_transactions for dt
    # When Hive/PySpark writes partitioned tables, files are under fact_transactions/dt=YYYY-MM-DD/
    df_fact = read_parquet_s3(curated_bucket, f"fact_transactions/dt={dt}/")
    curated_count = len(df_fact)

    failures: List[str] = []

    # Check 1: Row count reconciliation
    if curated_count != raw_count:
        failures.append(
            f"Curated row count mismatch: curated fact ({curated_count}) != raw ({raw_count})"
        )

    # If records exist, perform in-depth data checks
    if curated_count > 0:
        # Check 2: Null checks on key columns
        key_cols = ["txn_id", "user_id", "merchant_id", "amount", "phone_masked", "upi_id_hash"]
        for col in key_cols:
            if col in df_fact.columns:
                null_cnt = int(df_fact[col].isnull().sum())
                if null_cnt > 0:
                    failures.append(f"Column '{col}' in curated fact contains {null_cnt} NULLs")
            else:
                failures.append(f"Required column '{col}' is missing from curated fact")

        # Check 3: Partition isolation (if 'dt' column is preserved in the parquet or prefix)
        if "dt" in df_fact.columns:
            unique_dts = df_fact["dt"].dropna().unique().tolist()
            if unique_dts != [dt]:
                failures.append(
                    f"Partition isolation violation: expected dt=['{dt}'], found {unique_dts}"
                )

        # Check 4: PII leakage check
        if "name" in df_fact.columns:
            failures.append("PII leakage violation: raw 'name' column detected in curated fact_transactions")

        if "phone_masked" in df_fact.columns:
            # Masked phone should contain 'XXXXX'
            unmasked_phones = df_fact[~df_fact["phone_masked"].astype(str).str.contains("XXXXX")]
            if len(unmasked_phones) > 0:
                failures.append(f"PII leakage violation: {len(unmasked_phones)} unmasked phone numbers detected")

        if "upi_id_hash" in df_fact.columns:
            # SHA-256 hash must be exactly 64 hexadecimal characters
            invalid_hashes = df_fact[df_fact["upi_id_hash"].astype(str).str.len() != 64]
            if len(invalid_hashes) > 0:
                failures.append(f"Hash violation: {len(invalid_hashes)} invalid SHA-256 hashes detected in upi_id_hash")

    metrics = {
        "dt": dt,
        "raw_count": raw_count,
        "curated_count": curated_count,
        "reconciliation_passed": (curated_count == raw_count),
        "failures_count": len(failures),
    }

    if failures:
        err_msg = f"Curated DQ checks failed on dt={dt}: {'; '.join(failures)}"
        logger.error(
            err_msg,
            extra={
                "dag_id": dag_id,
                "task_id": task_id,
                "run_id": run_id,
                "logical_date": dt,
                "metrics": metrics,
            },
        )
        raise CuratedDataQualityError(err_msg)

    logger.info(f"Curated DQ checks PASSED for dt={dt}. Metrics: {metrics}")
    return metrics

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Curated Data Quality Checks")
    parser.add_argument("--dt", required=True, help="Logical date in YYYY-MM-DD format")
    args = parser.parse_args()

    run_dq_curated_checks(args.dt)
