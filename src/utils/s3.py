import io
import os
from typing import Any, Dict, List, Optional
import boto3
from botocore.client import Config
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

def get_s3_client():
    endpoint_url = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    if "minio:" in endpoint_url and os.getenv("RUNNING_ON_HOST"):
        endpoint_url = os.getenv("MINIO_EXTERNAL_ENDPOINT", "http://localhost:9000")

    aws_access_key = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
    aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
    region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )

def ensure_buckets(buckets: Optional[List[str]] = None):
    if buckets is None:
        buckets = [
            os.getenv("S3_BUCKET_RAW", "raw"),
            os.getenv("S3_BUCKET_CURATED", "curated"),
            os.getenv("S3_BUCKET_QUARANTINE", "quarantine"),
        ]
    s3 = get_s3_client()
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    for b in buckets:
        if b not in existing:
            s3.create_bucket(Bucket=b)

def upload_parquet(df: pd.DataFrame, bucket: str, key: str):
    """
    Writes a pandas DataFrame to S3 as Parquet.
    Coerces datetime timestamps to microseconds ('us') for Apache Spark compatibility.
    """
    clean_df = df.copy()
    for col in clean_df.columns:
        if pd.api.types.is_datetime64_any_dtype(clean_df[col]):
            # Cast nanoseconds to microseconds with UTC timezone
            clean_df[col] = pd.to_datetime(clean_df[col], utc=True).astype("datetime64[us, UTC]")

    table = pa.Table.from_pandas(clean_df)
    buf = io.BytesIO()
    pq.write_table(
        table,
        buf,
        compression="snappy",
        coerce_timestamps="us",
        allow_truncated_timestamps=True,
    )
    buf.seek(0)
    s3 = get_s3_client()
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())

def read_parquet_s3(bucket: str, prefix: str) -> pd.DataFrame:
    """
    Reads all Parquet objects matching a bucket and prefix into a single DataFrame.
    """
    s3 = get_s3_client()
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    contents = resp.get("Contents", [])
    if not contents:
        return pd.DataFrame()

    dfs = []
    for item in contents:
        key = item["Key"]
        if key.endswith(".parquet"):
            obj = s3.get_object(Bucket=bucket, Key=key)
            buf = io.BytesIO(obj["Body"].read())
            table = pq.read_table(buf)
            dfs.append(table.to_pandas())

    if dfs:
        return pd.concat(dfs, ignore_index=True)
    return pd.DataFrame()

def list_s3_prefixes(bucket: str, prefix: str) -> List[str]:
    """
    Lists common prefixes (e.g. partition folders) under a bucket.
    """
    s3 = get_s3_client()
    if prefix and not prefix.endswith("/"):
        prefix += "/"
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, Delimiter="/")
    prefixes = [p["Prefix"] for p in resp.get("CommonPrefixes", [])]
    return prefixes

def write_quarantine(bad_df: pd.DataFrame, dt: str, reason: str, metadata: Optional[Dict[str, Any]] = None):
    """
    Writes quarantined invalid records to S3 quarantine bucket.
    """
    if bad_df.empty:
        return
    quarantine_bucket = os.getenv("S3_BUCKET_QUARANTINE", "quarantine")
    quarantine_df = bad_df.copy()
    quarantine_df["quarantine_reason"] = reason
    quarantine_df["quarantined_at"] = pd.Timestamp.now(tz="UTC").isoformat()
    if metadata:
        for k, v in metadata.items():
            quarantine_df[f"meta_{k}"] = str(v)

    key = f"transactions/dt={dt}/quarantine_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    upload_parquet(quarantine_df, quarantine_bucket, key)
