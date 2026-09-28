import argparse
import os
import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType
from src.utils.logger import get_logger
from src.utils.spark import get_spark_session

logger = get_logger("transform_curated")

def build_curated_lakehouse(dt: str, spark: SparkSession = None) -> dict:
    """
    Builds the curated layer from raw transactions and snapshots:
    - fact_transactions (joined, PII masked & hashed)
    - daily_merchant_summary (merchant performance KPIs)
    - user_running_spend (cumulative, 7-day rolling, DoD change)
    - top_merchants_by_category (ranked window)
    Written partitioned by dt with dynamic overwrite.
    """
    if spark is None:
        spark = get_spark_session("CuratedLakehousePipeline")

    raw_bucket = os.getenv("S3_BUCKET_RAW", "raw")
    curated_bucket = os.getenv("S3_BUCKET_CURATED", "curated")

    logger.info(f"Starting curated transformations for dt={dt}")

    # Paths
    raw_txns_path = f"s3a://{raw_bucket}/transactions/dt={dt}/*.parquet"
    raw_users_path = f"s3a://{raw_bucket}/users/snapshot_dt={dt}/*.parquet"
    raw_merchants_path = f"s3a://{raw_bucket}/merchants/snapshot_dt={dt}/*.parquet"

    # 1. Read Raw Datasets
    logger.info(f"Reading raw transactions from {raw_txns_path}...")
    df_raw_txns = spark.read.parquet(raw_txns_path)
    df_users = spark.read.parquet(raw_users_path)
    df_merchants = spark.read.parquet(raw_merchants_path)

    txn_count = df_raw_txns.count()
    logger.info(f"Read {txn_count} raw transactions for dt={dt}.")

    # 2. Build fact_transactions (Masking & Hashing PII)
    # Phone masked: +91-XXXXX-12345
    # UPI ID hashed: SHA-256
    # Name: dropped
    users_clean = (
        df_users
        .select(
            F.col("user_id"),
            F.concat(
                F.lit("+91-XXXXX-"),
                F.substring(F.col("phone"), -5, 5)
            ).alias("phone_masked"),
            F.sha2(F.col("upi_id"), 256).alias("upi_id_hash"),
            F.col("city").alias("user_city"),
            F.col("kyc_status").alias("user_kyc_status"),
        )
    )

    merchants_clean = (
        df_merchants
        .select(
            F.col("merchant_id"),
            F.col("name").alias("merchant_name"),
            F.col("category").alias("merchant_category"),
            F.col("city").alias("merchant_city"),
        )
    )

    df_fact = (
        df_raw_txns
        .join(users_clean, on="user_id", how="left")
        .join(merchants_clean, on="merchant_id", how="left")
        .withColumn("dt", F.lit(dt))
        .select(
            "txn_id",
            "user_id",
            "phone_masked",
            "upi_id_hash",
            "user_city",
            "user_kyc_status",
            "merchant_id",
            "merchant_name",
            "merchant_category",
            "merchant_city",
            "amount",
            "currency",
            "status",
            "payment_method",
            "created_at",
            "updated_at",
            "dt"
        )
    )

    fact_output_path = f"s3a://{curated_bucket}/fact_transactions"
    logger.info(f"Writing fact_transactions to {fact_output_path} (partitioned by dt)...")
    (
        df_fact
        .write
        .mode("overwrite")
        .partitionBy("dt")
        .parquet(fact_output_path)
    )

    # 3. Build daily_merchant_summary
    logger.info("Computing daily_merchant_summary...")
    df_merchant_summary = (
        df_fact
        .groupBy("dt", "merchant_id", "merchant_name", "merchant_category")
        .agg(
            F.count("txn_id").alias("total_txns"),
            F.count(F.when(F.col("status") == "SUCCESS", 1)).alias("successful_txns"),
            F.count(F.when(F.col("status") == "FAILED", 1)).alias("failed_txns"),
            F.round(
                F.count(F.when(F.col("status") == "SUCCESS", 1)) / F.count("txn_id"),
                4
            ).alias("success_rate"),
            F.round(
                F.sum(F.when(F.col("status") == "SUCCESS", F.col("amount")).otherwise(0.0)),
                2
            ).alias("total_amount"),
            F.round(
                F.avg(F.when(F.col("status") == "SUCCESS", F.col("amount"))),
                2
            ).alias("avg_ticket_size")
        )
    )

    summary_output_path = f"s3a://{curated_bucket}/daily_merchant_summary"
    (
        df_merchant_summary
        .write
        .mode("overwrite")
        .partitionBy("dt")
        .parquet(summary_output_path)
    )

    # 4. Build user_running_spend
    # Window functions: running cumulative spend, 7-day rolling spend, and DoD spend change
    logger.info("Computing user_running_spend with window functions...")
    # Read fact_transactions up to this date to calculate historical windows
    all_facts = spark.read.parquet(fact_output_path)
    user_daily_spend = (
        all_facts
        .filter(F.col("status") == "SUCCESS")
        .groupBy("user_id", "dt")
        .agg(F.round(F.sum("amount"), 2).alias("daily_spend"))
    )

    user_window = Window.partitionBy("user_id").orderBy("dt")
    user_running_window = user_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    user_rolling_7d_window = user_window.rowsBetween(-6, Window.currentRow)

    df_user_spend = (
        user_daily_spend
        .withColumn("running_total_spend", F.round(F.sum("daily_spend").over(user_running_window), 2))
        .withColumn("rolling_7d_spend", F.round(F.sum("daily_spend").over(user_rolling_7d_window), 2))
        .withColumn("prev_day_spend", F.lag("daily_spend", 1).over(user_window))
        .withColumn(
            "dod_spend_change",
            F.round(F.col("daily_spend") - F.coalesce(F.col("prev_day_spend"), F.lit(0.0)), 2)
        )
        .filter(F.col("dt") == dt)  # Filter back to the active partition
    )

    user_spend_output_path = f"s3a://{curated_bucket}/user_running_spend"
    (
        df_user_spend
        .write
        .mode("overwrite")
        .partitionBy("dt")
        .parquet(user_spend_output_path)
    )

    # 5. Build top_merchants_by_category
    logger.info("Computing top_merchants_by_category using RANK() window function...")
    cat_window = Window.partitionBy("merchant_category").orderBy(F.col("total_amount").desc())

    df_top_merchants = (
        df_merchant_summary
        .withColumn("category_rank", F.rank().over(cat_window))
        .withColumn("category_row_num", F.row_number().over(cat_window))
        .filter(F.col("category_rank") <= 10)
    )

    top_merchants_output_path = f"s3a://{curated_bucket}/top_merchants_by_category"
    (
        df_top_merchants
        .write
        .mode("overwrite")
        .partitionBy("dt")
        .parquet(top_merchants_output_path)
    )

    logger.info(f"Curated transformations successfully written for dt={dt}.")
    return {
        "dt": dt,
        "fact_txns_count": txn_count,
        "tables_written": [
            "fact_transactions",
            "daily_merchant_summary",
            "user_running_spend",
            "top_merchants_by_category"
        ]
    }

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PySpark Curated Lakehouse Transforms")
    parser.add_argument("--dt", required=True, help="Logical date in YYYY-MM-DD format")
    args = parser.parse_args()

    build_curated_lakehouse(args.dt)
