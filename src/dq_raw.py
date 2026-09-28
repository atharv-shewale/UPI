import argparse
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
import pandas as pd
from src.utils.db import get_oltp_connection
from src.utils.logger import get_logger
from src.utils.s3 import read_parquet_s3, write_quarantine

logger = get_logger("dq_raw")

class DataQualityError(Exception):
    """Raised when a data quality gate fails."""
    pass

def validate_raw_dataframe(
    df_raw: pd.DataFrame,
    source_count: Optional[int] = None,
    window_start: Optional[datetime] = None,
    window_end: Optional[datetime] = None,
) -> Tuple[bool, List[str], pd.DataFrame, Dict[str, Any]]:
    """
    Modular in-memory validator for raw transactions DataFrame:
    - Row count reconciliation
    - Null key checks
    - Duplicate txn_id check
    - Amount > 0 check
    - Data freshness check
    Returns: (is_valid, list_of_failures, bad_rows_df, metrics_dict)
    """
    raw_count = len(df_raw)
    failures: List[str] = []
    bad_rows_list: List[pd.DataFrame] = []

    metrics = {
        "raw_count": raw_count,
        "source_count": source_count,
        "null_count": 0,
        "duplicate_count": 0,
        "invalid_amount_count": 0,
        "freshness_valid": True,
    }

    # 1. Row count reconciliation
    if source_count is not None and raw_count != source_count:
        failures.append(f"Row count mismatch: raw count ({raw_count}) != source count ({source_count})")

    if raw_count > 0:
        # 2. Null checks on key columns
        key_cols = ["txn_id", "user_id", "merchant_id", "amount", "created_at"]
        for col in key_cols:
            if col not in df_raw.columns:
                failures.append(f"Missing required key column: {col}")

        valid_cols = [c for c in key_cols if c in df_raw.columns]
        null_mask = df_raw[valid_cols].isnull().any(axis=1)
        null_count = int(null_mask.sum())
        metrics["null_count"] = null_count
        if null_count > 0:
            null_rows = df_raw[null_mask].copy()
            null_rows["quarantine_reason"] = "NULL_KEY_COLUMN"
            bad_rows_list.append(null_rows)
            failures.append(f"Found {null_count} rows with NULL in key columns")

        # 3. Duplicate txn_id check
        if "txn_id" in df_raw.columns:
            dup_mask = df_raw.duplicated(subset=["txn_id"], keep=False)
            dup_count = int(dup_mask.sum())
            metrics["duplicate_count"] = dup_count
            if dup_count > 0:
                dup_rows = df_raw[dup_mask].copy()
                dup_rows["quarantine_reason"] = "DUPLICATE_TXN_ID"
                bad_rows_list.append(dup_rows)
                failures.append(f"Found {dup_count} duplicate txn_id rows")

        # 4. Amount > 0 check
        if "amount" in df_raw.columns:
            invalid_amt_mask = df_raw["amount"] <= 0
            invalid_amt_count = int(invalid_amt_mask.sum())
            metrics["invalid_amount_count"] = invalid_amt_count
            if invalid_amt_count > 0:
                bad_amt_rows = df_raw[invalid_amt_mask].copy()
                bad_amt_rows["quarantine_reason"] = "NON_POSITIVE_AMOUNT"
                bad_rows_list.append(bad_amt_rows)
                failures.append(f"Found {invalid_amt_count} rows with non-positive amount (amount <= 0)")

        # 5. Data freshness check
        if "created_at" in df_raw.columns and window_start is not None and window_end is not None:
            created_at_series = pd.to_datetime(df_raw["created_at"], utc=True)
            min_ts = created_at_series.min()
            max_ts = created_at_series.max()
            w_start = pd.to_datetime(window_start, utc=True)
            w_end = pd.to_datetime(window_end, utc=True)

            if min_ts < w_start or max_ts >= w_end:
                metrics["freshness_valid"] = False
                failures.append(
                    f"Data freshness boundary breach: timestamps in partition range [{min_ts}, {max_ts}] "
                    f"exceed window [{w_start}, {w_end}]"
                )

    combined_bad = (
        pd.concat(bad_rows_list, ignore_index=True).drop_duplicates(subset=["txn_id"])
        if bad_rows_list
        else pd.DataFrame()
    )

    is_valid = len(failures) == 0
    return is_valid, failures, combined_bad, metrics

def run_dq_raw_checks(
    dt: str,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
    dag_id: str = "upi_daily_lakehouse",
    task_id: str = "dq_raw_checks",
    run_id: str = "manual_execution",
) -> Dict[str, Any]:
    raw_bucket = os.getenv("S3_BUCKET_RAW", "raw")
    prefix = f"transactions/dt={dt}/"

    logger.info(
        f"Starting DQ Raw checks for partition dt={dt} in s3://{raw_bucket}/{prefix}",
        extra={
            "dag_id": dag_id,
            "task_id": task_id,
            "run_id": run_id,
            "logical_date": dt,
        },
    )

    df_raw = read_parquet_s3(raw_bucket, prefix)

    if not start_time or not end_time:
        day_date = datetime.strptime(dt, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        w_start = day_date
        w_end = day_date + timedelta(days=1)
    else:
        w_start = datetime.fromisoformat(start_time.replace("Z", "+00:00"))
        w_end = datetime.fromisoformat(end_time.replace("Z", "+00:00"))

    conn = get_oltp_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM transactions WHERE created_at >= %s AND created_at < %s;",
                (w_start.isoformat(), w_end.isoformat()),
            )
            source_count = cur.fetchone()[0]
    finally:
        conn.close()

    is_valid, failures, bad_rows, metrics = validate_raw_dataframe(
        df_raw=df_raw,
        source_count=source_count,
        window_start=w_start,
        window_end=w_end,
    )

    metrics["table"] = "transactions"
    metrics["partition"] = f"dt={dt}"

    if not is_valid:
        if not bad_rows.empty:
            write_quarantine(
                bad_df=bad_rows,
                dt=dt,
                reason=",".join(failures),
                metadata={
                    "dag_id": dag_id,
                    "task_id": task_id,
                    "run_id": run_id,
                    "partition": f"dt={dt}",
                },
            )
            logger.info(f"Routed {len(bad_rows)} bad rows to quarantine.")

        err_summary = {
            "dag_id": dag_id,
            "task_id": task_id,
            "run_id": run_id,
            "logical_date": dt,
            "metrics": metrics,
            "failures": failures,
        }
        logger.error(f"DQ RAW GATE FAILED: {err_summary}")
        raise DataQualityError(f"Data quality checks failed on dt={dt}: {'; '.join(failures)}")

    logger.info(f"DQ RAW GATE PASSED for dt={dt}. Metrics: {metrics}")
    return metrics

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Raw Data Quality Checks")
    parser.add_argument("--dt", required=True, help="Logical date YYYY-MM-DD")
    parser.add_argument("--start", required=False, help="Window start timestamp")
    parser.add_argument("--end", required=False, help="Window end timestamp")
    parser.add_argument("--dag-id", default="upi_daily_lakehouse")
    parser.add_argument("--run-id", default="cli_run")
    args = parser.parse_args()

    run_dq_raw_checks(args.dt, args.start, args.end, dag_id=args.dag_id, run_id=args.run_id)
