import argparse
import os
import sys
from datetime import datetime, timedelta, timezone
import pandas as pd
from src.utils.db import get_oltp_connection
from src.utils.logger import get_logger
from src.utils.s3 import ensure_buckets, upload_parquet

logger = get_logger("extract")

def extract_to_raw(dt: str, start_time: str = None, end_time: str = None):
    """
    Extracts transactions for a specific logical date interval and snapshots users/merchants.
    Writes date-partitioned Parquet files to S3 raw bucket.
    """
    raw_bucket = os.getenv("S3_BUCKET_RAW", "raw")
    ensure_buckets([raw_bucket])

    if not start_time or not end_time:
        # Default to whole UTC day for the partition
        day_date = datetime.strptime(dt, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        start_time = day_date.isoformat()
        end_time = (day_date + timedelta(days=1)).isoformat()

    logger.info(
        f"Starting extraction for dt={dt} with window [{start_time} to {end_time}]"
    )

    conn = get_oltp_connection()
    try:
        # 1. Extract transactions in window
        txn_query = """
            SELECT txn_id, user_id, merchant_id, amount, currency, status, payment_method, created_at, updated_at
            FROM transactions
            WHERE created_at >= %s AND created_at < %s
            ORDER BY created_at ASC;
        """
        logger.info(f"Querying transactions between {start_time} and {end_time}...")
        df_txns = pd.read_sql_query(txn_query, conn, params=(start_time, end_time))
        txn_count = len(df_txns)
        logger.info(f"Extracted {txn_count} transactions for dt={dt}.")

        # Ensure correct types
        if not df_txns.empty:
            df_txns["amount"] = df_txns["amount"].astype(float)
            df_txns["created_at"] = pd.to_datetime(df_txns["created_at"])
            df_txns["updated_at"] = pd.to_datetime(df_txns["updated_at"])

        # Write to S3 raw partition
        txn_key = f"transactions/dt={dt}/part-00000.parquet"
        upload_parquet(df_txns, raw_bucket, txn_key)
        logger.info(f"Wrote {txn_count} records to s3://{raw_bucket}/{txn_key}")

        # 2. Snapshot Users
        users_query = "SELECT user_id, name, phone, upi_id, city, kyc_status, created_at, updated_at FROM users;"
        df_users = pd.read_sql_query(users_query, conn)
        users_key = f"users/snapshot_dt={dt}/users_snapshot.parquet"
        upload_parquet(df_users, raw_bucket, users_key)
        logger.info(f"Snapshot {len(df_users)} users to s3://{raw_bucket}/{users_key}")

        # 3. Snapshot Merchants
        merchants_query = "SELECT merchant_id, name, category, city, created_at FROM merchants;"
        df_merchants = pd.read_sql_query(merchants_query, conn)
        merchants_key = f"merchants/snapshot_dt={dt}/merchants_snapshot.parquet"
        upload_parquet(df_merchants, raw_bucket, merchants_key)
        logger.info(f"Snapshot {len(df_merchants)} merchants to s3://{raw_bucket}/{merchants_key}")

        return {
            "dt": dt,
            "transactions_extracted": txn_count,
            "users_snapshot": len(df_users),
            "merchants_snapshot": len(df_merchants),
        }

    finally:
        conn.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract OLTP data to S3 Raw")
    parser.add_argument("--dt", required=True, help="Logical date in YYYY-MM-DD format")
    parser.add_argument("--start", required=False, help="Interval start timestamp")
    parser.add_argument("--end", required=False, help="Interval end timestamp")
    args = parser.parse_args()

    extract_to_raw(args.dt, args.start, args.end)
