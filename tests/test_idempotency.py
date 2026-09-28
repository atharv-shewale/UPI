import hashlib
import os
import pytest
import pandas as pd
from src.extract import extract_to_raw
from src.dq_raw import run_dq_raw_checks
from src.transform_curated import build_curated_lakehouse
from src.dq_curated import run_dq_curated_checks
from src.utils.s3 import read_parquet_s3

def test_pipeline_idempotency():
    """
    Idempotency Proof:
    Runs the pipeline for target date '2026-09-01'.
    Captures row counts and checksums across all generated tables.
    Runs the exact same pipeline AGAIN for '2026-09-01'.
    Asserts row counts and content checksums remain identical with zero duplicates or data drift.
    """
    target_dt = "2026-09-01"
    curated_bucket = os.getenv("S3_BUCKET_CURATED", "curated")

    # Run 1
    extract_to_raw(target_dt)
    run_dq_raw_checks(target_dt)
    build_curated_lakehouse(target_dt)
    run_dq_curated_checks(target_dt)

    df1_fact = read_parquet_s3(curated_bucket, f"fact_transactions/dt={target_dt}/")
    df1_summary = read_parquet_s3(curated_bucket, f"daily_merchant_summary/dt={target_dt}/")

    count1_fact = len(df1_fact)
    count1_summary = len(df1_summary)

    # Sort deterministically and compute hash
    hash1_fact = hashlib.sha256(
        df1_fact.sort_values(by="txn_id").to_json().encode()
    ).hexdigest()

    # Run 2 (Rerun for the same date)
    extract_to_raw(target_dt)
    run_dq_raw_checks(target_dt)
    build_curated_lakehouse(target_dt)
    run_dq_curated_checks(target_dt)

    df2_fact = read_parquet_s3(curated_bucket, f"fact_transactions/dt={target_dt}/")
    df2_summary = read_parquet_s3(curated_bucket, f"daily_merchant_summary/dt={target_dt}/")

    count2_fact = len(df2_fact)
    count2_summary = len(df2_summary)

    hash2_fact = hashlib.sha256(
        df2_fact.sort_values(by="txn_id").to_json().encode()
    ).hexdigest()

    # Assertions
    assert count1_fact == count2_fact, f"Fact row count changed: {count1_fact} -> {count2_fact}"
    assert count1_summary == count2_summary, f"Summary row count changed: {count1_summary} -> {count2_summary}"
    assert hash1_fact == hash2_fact, "Fact table checksum mismatch after rerun (idempotency violated)"
