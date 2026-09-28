from datetime import datetime, timezone
import os
import pytest
import pandas as pd
from src.dq_raw import DataQualityError, run_dq_raw_checks
from src.utils.s3 import read_parquet_s3, upload_parquet

def test_fault_injection_quarantine_routing():
    """
    Fault-Injection Test:
    Injects null keys and duplicate records into test partition dt=9999-12-31.
    Asserts:
    1. run_dq_raw_checks raises DataQualityError.
    2. Faulty rows are routed to s3://quarantine/transactions/dt=9999-12-31/.
    3. Quarantined records contain valid audit metadata and quarantine_reason.
    """
    test_dt = "9999-12-31"
    raw_bucket = os.getenv("S3_BUCKET_RAW", "raw")
    quarantine_bucket = os.getenv("S3_BUCKET_QUARANTINE", "quarantine")

    # Corrupt dataset with null keys, duplicates, and negative amount
    corrupt_df = pd.DataFrame({
        "txn_id": ["fault_1", "fault_1", "fault_3"],  # Duplicate txn_id
        "user_id": ["u_ok", None, "u_ok"],            # Null user_id
        "merchant_id": ["m1", "m2", "m3"],
        "amount": [100.0, 50.0, -99.99],               # Negative amount
        "currency": ["INR", "INR", "INR"],
        "status": ["SUCCESS", "SUCCESS", "SUCCESS"],
        "payment_method": ["UPI", "UPI", "UPI"],
        "created_at": [
            datetime(9999, 12, 31, 10, 0, 0, tzinfo=timezone.utc),
            datetime(9999, 12, 31, 11, 0, 0, tzinfo=timezone.utc),
            datetime(9999, 12, 31, 12, 0, 0, tzinfo=timezone.utc),
        ],
        "updated_at": [
            datetime(9999, 12, 31, 10, 1, 0, tzinfo=timezone.utc),
            datetime(9999, 12, 31, 11, 1, 0, tzinfo=timezone.utc),
            datetime(9999, 12, 31, 12, 1, 0, tzinfo=timezone.utc),
        ],
    })

    # Upload corrupt data to raw bucket
    raw_key = f"transactions/dt={test_dt}/corrupt_part.parquet"
    upload_parquet(corrupt_df, raw_bucket, raw_key)

    # Assert that DQ raw check fails
    with pytest.raises(DataQualityError) as exc_info:
        run_dq_raw_checks(
            dt=test_dt,
            start_time="9999-12-31T00:00:00+00:00",
            end_time="10000-01-01T00:00:00+00:00",
            dag_id="test_fault_dag",
            task_id="test_dq_raw",
        )

    assert "Data quality checks failed" in str(exc_info.value)

    # Verify rows arrived in quarantine bucket
    quarantine_prefix = f"transactions/dt={test_dt}/"
    df_quarantine = read_parquet_s3(quarantine_bucket, quarantine_prefix)

    assert not df_quarantine.empty, "Expected quarantined rows in quarantine bucket"
    assert "quarantine_reason" in df_quarantine.columns
    assert "quarantined_at" in df_quarantine.columns
    assert "meta_dag_id" in df_quarantine.columns
    assert df_quarantine.iloc[0]["meta_dag_id"] == "test_fault_dag"
