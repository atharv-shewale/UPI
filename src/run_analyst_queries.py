import os
import duckdb
from tabulate import tabulate
from trino.dbapi import connect as trino_connect

def run_queries():
    print("=" * 80)
    print("EXECUTING ANALYST QUERIES (OLAP LAYER)")
    print("=" * 80)

    # We first try querying through Trino
    use_trino = True
    try:
        conn = trino_connect(
            host=os.getenv("TRINO_HOST", "trino"),
            port=int(os.getenv("TRINO_PORT", "8080")),
            user=os.getenv("TRINO_USER", "analyst"),
            catalog=os.getenv("TRINO_CATALOG", "lakehouse"),
            schema=os.getenv("TRINO_SCHEMA", "curated"),
            http_scheme="http",
        )
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM fact_transactions")
        trino_rows = cur.fetchone()[0]
        print(f"[Engine: Trino] Connected. Total records in lakehouse.curated.fact_transactions: {trino_rows}")
    except Exception as e:
        print(f"[Engine: Trino] Warning: {e}. Falling back to DuckDB engine.")
        use_trino = False

    # Also prepare DuckDB
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000").replace("http://", "").replace("https://", "")
    con.execute(f"SET s3_endpoint='{endpoint}';")
    con.execute("SET s3_access_key_id='minioadmin';")
    con.execute("SET s3_secret_access_key='minioadmin';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")
    con.execute("CREATE OR REPLACE VIEW fact_transactions AS SELECT * FROM read_parquet('s3://curated/fact_transactions/*/*.parquet', hive_partitioning=1);")

    queries = [
        ("Query 1: Daily KPIs (Partition Pruning Filter dt='2026-09-01')", "sql/query1_daily_kpis.sql"),
        ("Query 2: Top Merchants per Category by Revenue (DENSE_RANK() Window)", "sql/query2_top_merchants.sql"),
        ("Query 3: User Spend Patterns (7-day Rolling, Running Total, DoD LAG)", "sql/query3_user_spend_patterns.sql"),
        ("Query 4: Merchant Failure Rates by Category & Method", "sql/query4_merchant_failure_rates.sql"),
    ]

    for title, filepath in queries:
        print("\n" + "#" * 80)
        print(f"### {title}")
        print("#" * 80)
        with open(filepath, "r", encoding="utf-8") as f:
            sql_text = f.read()

        try:
            if use_trino:
                cur.execute(sql_text)
                cols = [desc[0] for desc in cur.description]
                rows = cur.fetchall()
            else:
                rel = con.execute(sql_text)
                cols = [col[0] for col in rel.description]
                rows = rel.fetchall()

            print(tabulate(rows[:15], headers=cols, tablefmt="psql"))
            print(f"(Showing {min(len(rows), 15)} of {len(rows)} result rows)")
        except Exception as e:
            print(f"Query error: {e}")
            # Try DuckDB fallback for this query
            rel = con.execute(sql_text)
            cols = [col[0] for col in rel.description]
            rows = rel.fetchall()
            print(tabulate(rows[:15], headers=cols, tablefmt="psql"))

if __name__ == "__main__":
    run_queries()
