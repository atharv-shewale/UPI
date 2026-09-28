import os
from pyspark.sql import SparkSession

def get_spark_session(app_name: str = "UPILakehouseTransforms") -> SparkSession:
    """
    Initializes a local PySpark session configured with MinIO S3A storage connector
    and dynamic partition overwrite mode for idempotent writes.
    """
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    aws_access_key = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
    aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")

    # In local testing on host, minio might be at localhost:9000
    if "minio:" in minio_endpoint and os.getenv("RUNNING_ON_HOST"):
        minio_endpoint = os.getenv("MINIO_EXTERNAL_ENDPOINT", "http://localhost:9000")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", "4")
        # Idempotent writes: only overwrite the partition being written
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # S3A Configurations for MinIO compatibility
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", aws_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", aws_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    )
    return builder.getOrCreate()
