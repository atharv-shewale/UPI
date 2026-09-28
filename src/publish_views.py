import argparse
import os
import sys
import duckdb
from trino.dbapi import connect as trino_connect
from src.utils.logger import get_logger

logger = get_logger("publish_views")

def publish_trino_views(dt: str) -> bool:
    """
    Registers curated Parquet tables and creates analyst views in Trino via Hive connector.
    """
    trino_host = os.getenv("TRINO_HOST", "trino")
    trino_port = int(os.getenv("TRINO_PORT", "8080"))
    trino_user = os.getenv("TRINO_USER", "analyst")
    catalog = os.getenv("TRINO_CATALOG", "lakehouse")
    schema = os.getenv("TRINO_SCHEMA", "curated")
    curated_bucket = os.getenv("S3_BUCKET_CURATED", "curated")

    logger.info(f"Connecting to Trino at {trino_host}:{trino_port}...")
    try:
        conn = trino_connect(
            host=trino_host,
            port=trino_port,
            user=trino_user,
            catalog=catalog,
            schema=schema,
            http_scheme="http"
        )
        cur = conn.cursor()

        # 1. Create schema
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} WITH (location = 's3a://{curated_bucket}/')")

        # 2. Register tables (external hive tables over Parquet)
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {catalog}.{schema}.fact_transactions (
                txn_id VARCHAR,
                user_id VARCHAR,
                phone_masked VARCHAR,
                upi_id_hash VARCHAR,
                user_city VARCHAR,
                user_kyc_status VARCHAR,
                merchant_id VARCHAR,
                merchant_name VARCHAR,
                merchant_category VARCHAR,
                merchant_city VARCHAR,
                amount DOUBLE,
                currency VARCHAR,
                status VARCHAR,
                payment_method VARCHAR,
                created_at TIMESTAMP,
                updated_at TIMESTAMP,
                dt VARCHAR
            )
            WITH (
                format = 'PARQUET',
                external_location = 's3a://{curated_bucket}/fact_transactions',
                partitioned_by = ARRAY['dt']
            )
        """)

        # Call system procedure to register any new partitions
        try:
            cur.execute(f"CALL {catalog}.system.sync_partition_metadata('{schema}', 'fact_transactions', 'FULL')")
        except Exception as e:
            logger.warning(f"Trino sync partition warning: {e}")

        # 3. Create reusable analyst views
        cur.execute(f"""
            CREATE OR REPLACE VIEW {catalog}.{schema}.v_daily_success_rate AS
            SELECT
                dt,
                COUNT(txn_id) AS total_transactions,
                COUNT(CASE WHEN status = 'SUCCESS' THEN 1 END) AS successful_transactions,
                COUNT(CASE WHEN status = 'FAILED' THEN 1 END) AS failed_transactions,
                ROUND(COUNT(CASE WHEN status = 'SUCCESS' THEN 1.0 END) / COUNT(txn_id), 4) AS success_rate,
                ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0.0 END), 2) AS total_volume_inr
            FROM {catalog}.{schema}.fact_transactions
            GROUP BY dt
        """)

        cur.execute(f"""
            CREATE OR REPLACE VIEW {catalog}.{schema}.v_top_merchants AS
            SELECT
                dt,
                merchant_category,
                merchant_name,
                merchant_city,
                COUNT(txn_id) AS total_orders,
                ROUND(SUM(amount), 2) AS total_revenue_inr,
                DENSE_RANK() OVER (PARTITION BY dt, merchant_category ORDER BY SUM(amount) DESC) AS category_rank
            FROM {catalog}.{schema}.fact_transactions
            WHERE status = 'SUCCESS'
            GROUP BY dt, merchant_category, merchant_name, merchant_city
        """)

        cur.execute(f"""
            CREATE OR REPLACE VIEW {catalog}.{schema}.v_user_spend_summary AS
            WITH daily_user_spend AS (
                SELECT
                    user_id,
                    user_city,
                    dt,
                    ROUND(SUM(amount), 2) AS day_spend
                FROM {catalog}.{schema}.fact_transactions
                WHERE status = 'SUCCESS'
                GROUP BY user_id, user_city, dt
            )
            SELECT
                user_id,
                user_city,
                dt,
                day_spend,
                ROUND(SUM(day_spend) OVER (PARTITION BY user_id ORDER BY dt ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS cumulative_spend,
                ROUND(AVG(day_spend) OVER (PARTITION BY user_id ORDER BY dt ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS rolling_7d_avg_daily_spend,
                ROUND(day_spend - COALESCE(LAG(day_spend, 1) OVER (PARTITION BY user_id ORDER BY dt), 0.0), 2) AS dod_spend_change
            FROM daily_user_spend
        """)

        logger.info("Successfully published tables and views in Trino.")
        return True

    except Exception as e:
        logger.warning(f"Could not publish views to Trino: {e}")
        return False

def publish_duckdb_views(dt: str):
    """
    Fallback/Complementary OLAP Engine:
    Initializes DuckDB with httpfs S3 connection to MinIO and registers lakehouse views.
    """
    logger.info("Publishing views to DuckDB OLAP engine...")
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    if "minio:" in minio_endpoint and os.getenv("RUNNING_ON_HOST"):
        minio_endpoint = os.getenv("MINIO_EXTERNAL_ENDPOINT", "http://localhost:9000")

    aws_access_key = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
    aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
    curated_bucket = os.getenv("S3_BUCKET_CURATED", "curated")

    db_path = os.getenv("DUCKDB_PATH", "lakehouse.duckdb")
    con = duckdb.connect(db_path)

    # Configure DuckDB S3 / MinIO access
    con.execute("INSTALL httpfs; LOAD httpfs;")
    endpoint_clean = minio_endpoint.replace("http://", "").replace("https://", "")
    use_ssl = "false" if minio_endpoint.startswith("http://") else "true"

    con.execute(f"SET s3_endpoint='{endpoint_clean}';")
    con.execute(f"SET s3_access_key_id='{aws_access_key}';")
    con.execute(f"SET s3_secret_access_key='{aws_secret_key}';")
    con.execute(f"SET s3_use_ssl={use_ssl};")
    con.execute("SET s3_url_style='path';")

    fact_s3_pattern = f"s3://{curated_bucket}/fact_transactions/*/*.parquet"

    # Create DuckDB Views
    con.execute(f"""
        CREATE OR REPLACE VIEW fact_transactions AS
        SELECT * FROM read_parquet('{fact_s3_pattern}', hive_partitioning=1);
    """)

    con.execute("""
        CREATE OR REPLACE VIEW v_daily_success_rate AS
        SELECT
            dt,
            COUNT(txn_id) AS total_transactions,
            COUNT(CASE WHEN status = 'SUCCESS' THEN 1 END) AS successful_transactions,
            COUNT(CASE WHEN status = 'FAILED' THEN 1 END) AS failed_transactions,
            ROUND(COUNT(CASE WHEN status = 'SUCCESS' THEN 1.0 END) / COUNT(txn_id), 4) AS success_rate,
            ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0.0 END), 2) AS total_volume_inr
        FROM fact_transactions
        GROUP BY dt;
    """)

    con.execute("""
        CREATE OR REPLACE VIEW v_top_merchants AS
        SELECT
            dt,
            merchant_category,
            merchant_name,
            merchant_city,
            COUNT(txn_id) AS total_orders,
            ROUND(SUM(amount), 2) AS total_revenue_inr,
            DENSE_RANK() OVER (PARTITION BY dt, merchant_category ORDER BY SUM(amount) DESC) AS category_rank
        FROM fact_transactions
        WHERE status = 'SUCCESS'
        GROUP BY dt, merchant_category, merchant_name, merchant_city;
    """)

    con.execute("""
        CREATE OR REPLACE VIEW v_user_spend_summary AS
        WITH daily_user_spend AS (
            SELECT
                user_id,
                user_city,
                dt,
                ROUND(SUM(amount), 2) AS day_spend
            FROM fact_transactions
            WHERE status = 'SUCCESS'
            GROUP BY user_id, user_city, dt
        )
        SELECT
            user_id,
            user_city,
            dt,
            day_spend,
            ROUND(SUM(day_spend) OVER (PARTITION BY user_id ORDER BY dt ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS cumulative_spend,
            ROUND(AVG(day_spend) OVER (PARTITION BY user_id ORDER BY dt ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS rolling_7d_avg_daily_spend,
            ROUND(day_spend - COALESCE(LAG(day_spend, 1) OVER (PARTITION BY user_id ORDER BY dt), 0.0), 2) AS dod_spend_change
        FROM daily_user_spend;
    """)

    logger.info("Successfully published tables and views in DuckDB OLAP engine.")
    con.close()

def publish_views(dt: str):
    success = publish_trino_views(dt)
    if not success:
        logger.info("Trino was unavailable or returned an error; using DuckDB OLAP engine.")
        publish_duckdb_views(dt)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish Lakehouse Tables and Analyst Views")
    parser.add_argument("--dt", required=True, help="Logical date in YYYY-MM-DD format")
    args = parser.parse_args()

    publish_views(args.dt)
