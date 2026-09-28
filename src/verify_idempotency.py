import os
import duckdb
from src.extract import extract_to_raw
from src.dq_raw import run_dq_raw_checks
from src.transform_curated import build_curated_lakehouse
from src.dq_curated import run_dq_curated_checks

def verify_rerun_idempotency():
    target_dt = "2026-09-01"
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000").replace("http://", "").replace("https://", "")

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{endpoint}';")
    con.execute("SET s3_access_key_id='minioadmin';")
    con.execute("SET s3_secret_access_key='minioadmin';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")

    def get_count():
        return con.execute(f"""
            SELECT count(*) 
            FROM read_parquet('s3://curated/fact_transactions/*/*.parquet', hive_partitioning=1)
            WHERE dt = '{target_dt}'
        """).fetchone()[0]

    count_before = get_count()
    print("=" * 70)
    print(f"IDEMPOTENCY TEST FOR PARTITION: dt={target_dt}")
    print(f"Row count BEFORE rerun: {count_before}")
    print("=" * 70)

    print("\n--- Executing Full Pipeline Rerun for dt=2026-09-01 ---")
    extract_to_raw(target_dt)
    run_dq_raw_checks(target_dt)
    build_curated_lakehouse(target_dt)
    run_dq_curated_checks(target_dt)
    print("--- Pipeline Rerun Completed ---\n")

    count_after = get_count()
    print("=" * 70)
    print(f"Row count AFTER rerun:  {count_after}")
    print(f"Count Difference:       {count_after - count_before}")
    print(f"Idempotency Verified:   {count_before == count_after}")
    print("=" * 70)

if __name__ == "__main__":
    verify_rerun_idempotency()
