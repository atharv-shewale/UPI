import os
import time
from datetime import datetime, timezone
import duckdb
from tabulate import tabulate

def run_benchmark():
    print("=" * 80)
    print("UPI Lakehouse Benchmark: Partition Pruning vs Full Table Scan")
    print("=" * 80)

    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    if "minio:" in minio_endpoint and os.getenv("RUNNING_ON_HOST"):
        minio_endpoint = os.getenv("MINIO_EXTERNAL_ENDPOINT", "http://localhost:9000")

    aws_access_key = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
    aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
    curated_bucket = os.getenv("S3_BUCKET_CURATED", "curated")

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")

    endpoint_clean = minio_endpoint.replace("http://", "").replace("https://", "")
    use_ssl = "false" if minio_endpoint.startswith("http://") else "true"
    con.execute(f"SET s3_endpoint='{endpoint_clean}';")
    con.execute(f"SET s3_access_key_id='{aws_access_key}';")
    con.execute(f"SET s3_secret_access_key='{aws_secret_key}';")
    con.execute(f"SET s3_use_ssl={use_ssl};")
    con.execute("SET s3_url_style='path';")

    fact_pattern = f"s3://{curated_bucket}/fact_transactions/*/*.parquet"

    # Register view with hive partitioning enabled
    con.execute(f"""
        CREATE OR REPLACE VIEW fact_transactions AS
        SELECT * FROM read_parquet('{fact_pattern}', hive_partitioning=1);
    """)

    # 1. Total row count across all partitions
    total_rows = con.execute("SELECT COUNT(*) FROM fact_transactions").fetchone()[0]
    distinct_dts = [row[0] for row in con.execute("SELECT DISTINCT dt FROM fact_transactions ORDER BY dt").fetchall()]
    target_dt = distinct_dts[0] if distinct_dts else "2026-09-01"

    # 2. Benchmark Query A: With Partition Filter (Pruning)
    query_pruned = f"""
        SELECT
            dt,
            COUNT(txn_id) AS txn_count,
            ROUND(SUM(amount), 2) AS total_amount,
            ROUND(AVG(amount), 2) AS avg_amount
        FROM fact_transactions
        WHERE dt = '{target_dt}'
        GROUP BY dt
    """

    # Warmup and measurement
    t0 = time.perf_counter()
    con.execute(query_pruned).fetchall()
    t1 = time.perf_counter()
    time_pruned_ms = (t1 - t0) * 1000.0

    rows_pruned = con.execute(f"SELECT COUNT(*) FROM fact_transactions WHERE dt = '{target_dt}'").fetchone()[0]

    # Explain Analyze for pruned query
    explain_pruned = con.execute(f"EXPLAIN ANALYZE {query_pruned}").fetchall()
    explain_pruned_str = "\n".join([str(row[1]) if len(row) > 1 else str(row[0]) for row in explain_pruned])

    # 3. Benchmark Query B: Full Table Scan (No partition filter)
    query_full = """
        SELECT
            'ALL_DATES' AS dt,
            COUNT(txn_id) AS txn_count,
            ROUND(SUM(amount), 2) AS total_amount,
            ROUND(AVG(amount), 2) AS avg_amount
        FROM fact_transactions
    """

    t2 = time.perf_counter()
    con.execute(query_full).fetchall()
    t3 = time.perf_counter()
    time_full_ms = (t3 - t2) * 1000.0

    explain_full = con.execute(f"EXPLAIN ANALYZE {query_full}").fetchall()
    explain_full_str = "\n".join([str(row[1]) if len(row) > 1 else str(row[0]) for row in explain_full])

    # Calculations
    pct_less_scanned = ((total_rows - rows_pruned) / total_rows * 100.0) if total_rows > 0 else 0.0
    speedup = (time_full_ms / time_pruned_ms) if time_pruned_ms > 0 else 1.0

    print(f"Total Rows in Lakehouse:       {total_rows:,}")
    print(f"Target Partition (dt):          {target_dt}")
    print(f"Rows in Target Partition:       {rows_pruned:,}")
    print(f"% Less Data Scanned:           {pct_less_scanned:.2f}%")
    print(f"Partition Pruned Runtime:      {time_pruned_ms:.2f} ms")
    print(f"Full Scan Runtime:             {time_full_ms:.2f} ms")
    print(f"Speedup Factor:                {speedup:.2f}x")

    # Generate results table
    table_data = [
        ["Query Mode", "Partition Filter", "Rows Scanned", "Runtime (ms)", "Relative Data Scanned"],
        ["Partition Filter (Pruned)", f"WHERE dt = '{target_dt}'", f"{rows_pruned:,}", f"{time_pruned_ms:.2f}", f"{(rows_pruned/total_rows)*100:.1f}%"],
        ["Full Table Scan", "None (Scan All)", f"{total_rows:,}", f"{time_full_ms:.2f}", "100.0%"],
    ]
    md_table = tabulate(table_data, headers="firstrow", tablefmt="pipe")

    # Write benchmarks/results.md
    results_path = os.path.join(os.path.dirname(__file__), "results.md")
    content = f"""# Lakehouse Partition Pruning Benchmark Results

Executed on: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}  
Engine: DuckDB OLAP (Direct S3 / MinIO Parquet Hive Partition Reader)

## Executive Summary
- **Total Lakehouse Rows:** {total_rows:,}
- **Rows in Filtered Partition (`dt='{target_dt}'`):** {rows_pruned:,}
- **Data Reduction via Partition Pruning:** **{pct_less_scanned:.2f}% less data scanned**
- **Query Execution Speedup:** **{speedup:.2f}x faster**

## Performance Metrics Table

{md_table}

## Cost & Architectural Implications
1. **Cloud Egress & S3 API Cost Reduction**:
   In AWS S3 or Google Cloud Storage, analytical queries that do not leverage partition pruning must issue `GET` requests and stream every object across the entire dataset. In our benchmark, filtering by `dt` eliminated **{pct_less_scanned:.2f}%** of I/O operations and network payload.
2. **Compute Memory Footprint**:
   The query engine's buffer manager only needs to keep the target partition in memory, drastically reducing peak heap consumption and avoiding Out-Of-Memory (OOM) failures on low-resource environments (e.g. 8GB RAM laptops).
3. **Storage Engine Efficiency**:
   Because files are organized under `fact_transactions/dt=YYYY-MM-DD/`, the query planner inspects directory metadata during planning and completely skips downloading non-matching Parquet footers and row groups.

## EXPLAIN ANALYZE Summary

### 1. Partition Filter Query:
```sql
{query_pruned.strip()}
```

Execution Plan (Pruned):
```
{explain_pruned_str}
```

### 2. Full Scan Query:
```sql
{query_full.strip()}
```

Execution Plan (Full Scan):
```
{explain_full_str}
```
"""
    with open(results_path, "w", encoding="utf-8") as f:
        f.write(content)

    print(f"\nSuccessfully wrote benchmark report to: {results_path}")
    con.close()

if __name__ == "__main__":
    run_benchmark()
