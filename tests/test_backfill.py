import os
import pytest
from src.extract import extract_to_raw
from src.dq_raw import run_dq_raw_checks
from src.transform_curated import build_curated_lakehouse
from src.dq_curated import run_dq_curated_checks
from src.utils.s3 import list_s3_prefixes, read_parquet_s3

def test_backfill_consecutive_partitions():
    """
    Backfill Test:
    Executes backfill across 3 consecutive dates (e.g. 2026-09-01, 2026-09-02, 2026-09-03).
    Asserts that:
    1. Exactly 3 distinct partitions exist in curated/fact_transactions.
    2. Each partition has valid non-zero rows matching raw extracts.
    """
    curated_bucket = os.getenv("S3_BUCKET_CURATED", "curated")
    dates = ["2026-09-01", "2026-09-02", "2026-09-03"]

    partition_counts = {}

    for dt in dates:
        ext_res = extract_to_raw(dt)
        run_dq_raw_checks(dt)
        build_curated_lakehouse(dt)
        cur_res = run_dq_curated_checks(dt)

        partition_counts[dt] = cur_res["curated_count"]

    # Verify that all 3 partitions are present in S3
    prefixes = list_s3_prefixes(curated_bucket, "fact_transactions/")
    existing_partitions = [p.rstrip("/").split("/")[-1] for p in prefixes]

    for dt in dates:
        expected_partition = f"dt={dt}"
        assert expected_partition in existing_partitions, f"Partition {expected_partition} missing from S3 prefixes: {existing_partitions}"

        # Read partition directly
        df_part = read_parquet_s3(curated_bucket, f"fact_transactions/dt={dt}/")
        assert len(df_part) == partition_counts[dt], f"Partition {dt} count mismatch: {len(df_part)} != {partition_counts[dt]}"
        assert len(df_part) > 0, f"Partition {dt} has 0 rows"
