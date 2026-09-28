import hashlib
import pytest
import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("TestCuratedTransforms")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()

def test_fact_transform_pii_masking_and_hashing(spark):
    users_data = [
        ("u1", "Aarav Sharma", "+91-98765-43210", "aarav1@okaxis", "Bengaluru", "VERIFIED"),
        ("u2", "Pooja Patel", "+91-87654-32109", "pooja2@oksbi", "Mumbai", "VERIFIED"),
    ]
    users_df = spark.createDataFrame(
        users_data,
        ["user_id", "name", "phone", "upi_id", "city", "kyc_status"]
    )

    merchants_data = [
        ("m1", "BigBasket", "GROCERY", "Bengaluru"),
    ]
    merchants_df = spark.createDataFrame(
        merchants_data,
        ["merchant_id", "name", "category", "city"]
    )

    txns_data = [
        ("t1", "u1", "m1", 500.0, "INR", "SUCCESS", "UPI", "2026-09-01 10:00:00", "2026-09-01 10:01:00"),
        ("t2", "u2", "m1", 250.0, "INR", "FAILED", "UPI", "2026-09-01 11:00:00", "2026-09-01 11:01:00"),
    ]
    txns_df = spark.createDataFrame(
        txns_data,
        ["txn_id", "user_id", "merchant_id", "amount", "currency", "status", "payment_method", "created_at", "updated_at"]
    )

    # Transform
    users_clean = (
        users_df.select(
            F.col("user_id"),
            F.concat(F.lit("+91-XXXXX-"), F.substring(F.col("phone"), -5, 5)).alias("phone_masked"),
            F.sha2(F.col("upi_id"), 256).alias("upi_id_hash"),
            F.col("city").alias("user_city"),
            F.col("kyc_status").alias("user_kyc_status"),
        )
    )
    merchants_clean = (
        merchants_df.select(
            F.col("merchant_id"),
            F.col("name").alias("merchant_name"),
            F.col("category").alias("merchant_category"),
            F.col("city").alias("merchant_city"),
        )
    )

    fact_df = (
        txns_df
        .join(users_clean, on="user_id", how="left")
        .join(merchants_clean, on="merchant_id", how="left")
        .withColumn("dt", F.lit("2026-09-01"))
    )

    cols = fact_df.columns
    # 1. PII Check: Name must be dropped
    assert "name" not in cols

    rows = {row["txn_id"]: row for row in fact_df.collect()}

    # 2. Phone must be masked
    assert rows["t1"]["phone_masked"] == "+91-XXXXX-43210"
    assert rows["t2"]["phone_masked"] == "+91-XXXXX-32109"

    # 3. UPI ID must be SHA-256 hashed
    expected_u1_hash = hashlib.sha256("aarav1@okaxis".encode()).hexdigest()
    assert rows["t1"]["upi_id_hash"] == expected_u1_hash
    assert len(rows["t1"]["upi_id_hash"]) == 64

def test_merchant_summary_and_window_functions(spark):
    sample_facts = [
        ("t1", "m1", "BigBasket", "GROCERY", 500.0, "SUCCESS", "2026-09-01"),
        ("t2", "m1", "BigBasket", "GROCERY", 300.0, "SUCCESS", "2026-09-01"),
        ("t3", "m1", "BigBasket", "GROCERY", 200.0, "FAILED", "2026-09-01"),
        ("t4", "m2", "Zepto", "GROCERY", 1200.0, "SUCCESS", "2026-09-01"),
    ]
    df = spark.createDataFrame(
        sample_facts,
        ["txn_id", "merchant_id", "merchant_name", "merchant_category", "amount", "status", "dt"]
    )

    summary = (
        df.groupBy("dt", "merchant_id", "merchant_name", "merchant_category")
        .agg(
            F.count("txn_id").alias("total_txns"),
            F.count(F.when(F.col("status") == "SUCCESS", 1)).alias("successful_txns"),
            F.round(
                F.count(F.when(F.col("status") == "SUCCESS", 1)) / F.count("txn_id"),
                4
            ).alias("success_rate"),
            F.round(F.sum(F.when(F.col("status") == "SUCCESS", F.col("amount")).otherwise(0.0)), 2).alias("total_amount")
        )
    )

    rows = {r["merchant_id"]: r for r in summary.collect()}
    # BigBasket: 3 txns, 2 success, 1 fail -> 66.67% success rate, 800 total amount
    assert rows["m1"]["total_txns"] == 3
    assert rows["m1"]["successful_txns"] == 2
    assert rows["m1"]["success_rate"] == 0.6667
    assert rows["m1"]["total_amount"] == 800.0

    # Top merchant ranking
    cat_window = Window.partitionBy("merchant_category").orderBy(F.col("total_amount").desc())
    ranked = summary.withColumn("rank", F.rank().over(cat_window))
    ranked_rows = {r["merchant_id"]: r["rank"] for r in ranked.collect()}
    assert ranked_rows["m2"] == 1  # Zepto total_amount=1200
    assert ranked_rows["m1"] == 2  # BigBasket total_amount=800
