# Lakehouse Partition Pruning Benchmark Results

Executed on: 2026-09-28 20:29:22 UTC  
Engine: DuckDB OLAP (Direct S3 / MinIO Parquet Hive Partition Reader)

## Executive Summary
- **Total Lakehouse Rows:** 249,253
- **Rows in Filtered Partition (`dt='2026-09-01'`):** 16,673
- **Data Reduction via Partition Pruning:** **93.31% less data scanned**
- **Query Execution Speedup:** **2.91x faster**

## Performance Metrics Table

| Query Mode                | Partition Filter        | Rows Scanned   |   Runtime (ms) | Relative Data Scanned   |
|:--------------------------|:------------------------|:---------------|---------------:|:------------------------|
| Partition Filter (Pruned) | WHERE dt = '2026-09-01' | 16,673         |          26.01 | 6.7%                    |
| Full Table Scan           | None (Scan All)         | 249,253        |          75.64 | 100.0%                  |

## Cost & Architectural Implications
1. **Cloud Egress & S3 API Cost Reduction**:
   In AWS S3 or Google Cloud Storage, analytical queries that do not leverage partition pruning must issue `GET` requests and stream every object across the entire dataset. In our benchmark, filtering by `dt` eliminated **93.31%** of I/O operations and network payload.
2. **Compute Memory Footprint**:
   The query engine's buffer manager only needs to keep the target partition in memory, drastically reducing peak heap consumption and avoiding Out-Of-Memory (OOM) failures on low-resource environments (e.g. 8GB RAM laptops).
3. **Storage Engine Efficiency**:
   Because files are organized under `fact_transactions/dt=YYYY-MM-DD/`, the query planner inspects directory metadata during planning and completely skips downloading non-matching Parquet footers and row groups.

## EXPLAIN ANALYZE Summary

### 1. Partition Filter Query:
```sql
SELECT
            dt,
            COUNT(txn_id) AS txn_count,
            ROUND(SUM(amount), 2) AS total_amount,
            ROUND(AVG(amount), 2) AS avg_amount
        FROM fact_transactions
        WHERE dt = '2026-09-01'
        GROUP BY dt
```

Execution Plan (Pruned):
```
┌─────────────────────────────────────┐
│┌───────────────────────────────────┐│
││    Query Profiling Information    ││
│└───────────────────────────────────┘│
└─────────────────────────────────────┘
EXPLAIN ANALYZE          SELECT             dt,             COUNT(txn_id) AS txn_count,             ROUND(SUM(amount), 2) AS total_amount,             ROUND(AVG(amount), 2) AS avg_amount         FROM fact_transactions         WHERE dt = '2026-09-01'         GROUP BY dt     
┌─────────────────────────────────────┐
│┌───────────────────────────────────┐│
││            HTTP Stats:            ││
││                                   ││
││           in: 199.8 KiB           ││
││            out: 0 bytes           ││
││              #HEAD: 1             ││
││              #GET: 5              ││
││              #PUT: 0              ││
││              #POST: 0             ││
│└───────────────────────────────────┘│
└─────────────────────────────────────┘
┌─────────────────────────────────────┐
│┌───────────────────────────────────┐│
││        Total Time: 0.0106s        ││
│└───────────────────────────────────┘│
└─────────────────────────────────────┘
┌───────────────────────────┐
│      RESULT_COLLECTOR     │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             0             │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│      EXPLAIN_ANALYZE      │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             0             │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│         PROJECTION        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             dt            │
│         txn_count         │
│        total_amount       │
│         avg_amount        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             1             │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│       HASH_GROUP_BY       │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             #0            │
│        count_star()       │
│          sum(#1)          │
│          avg(#2)          │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             1             │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│         PROJECTION        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             dt            │
│           amount          │
│           amount          │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│           16673           │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│       READ_PARQUET        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│           txn_id          │
│           amount          │
│             dt            │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│ File Filters: (dt = '2026 │
│       -09-01'::DATE)      │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│         EC: 16673         │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│           16673           │
│          (0.01s)          │
└───────────────────────────┘                             

```

### 2. Full Scan Query:
```sql
SELECT
            'ALL_DATES' AS dt,
            COUNT(txn_id) AS txn_count,
            ROUND(SUM(amount), 2) AS total_amount,
            ROUND(AVG(amount), 2) AS avg_amount
        FROM fact_transactions
```

Execution Plan (Full Scan):
```
┌─────────────────────────────────────┐
│┌───────────────────────────────────┐│
││    Query Profiling Information    ││
│└───────────────────────────────────┘│
└─────────────────────────────────────┘
EXPLAIN ANALYZE          SELECT             'ALL_DATES' AS dt,             COUNT(txn_id) AS txn_count,             ROUND(SUM(amount), 2) AS total_amount,             ROUND(AVG(amount), 2) AS avg_amount         FROM fact_transactions     
┌─────────────────────────────────────┐
│┌───────────────────────────────────┐│
││            HTTP Stats:            ││
││                                   ││
││            in: 2.8 MiB            ││
││            out: 0 bytes           ││
││             #HEAD: 15             ││
││              #GET: 61             ││
││              #PUT: 0              ││
││              #POST: 0             ││
│└───────────────────────────────────┘│
└─────────────────────────────────────┘
┌─────────────────────────────────────┐
│┌───────────────────────────────────┐│
││        Total Time: 0.0436s        ││
│└───────────────────────────────────┘│
└─────────────────────────────────────┘
┌───────────────────────────┐
│      RESULT_COLLECTOR     │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             0             │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│      EXPLAIN_ANALYZE      │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             0             │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│         PROJECTION        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             dt            │
│         txn_count         │
│        total_amount       │
│         avg_amount        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             1             │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│    UNGROUPED_AGGREGATE    │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│         count(#0)         │
│          sum(#1)          │
│          avg(#2)          │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│             1             │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│         PROJECTION        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│           txn_id          │
│           amount          │
│           amount          │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│           249253          │
│          (0.00s)          │
└─────────────┬─────────────┘                             
┌─────────────┴─────────────┐
│       READ_PARQUET        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│           txn_id          │
│           amount          │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│         EC: 250095        │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   │
│           249253          │
│          (0.23s)          │
└───────────────────────────┘                             

```
