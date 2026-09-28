import os
import boto3

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
)

for bucket in ["raw", "curated", "quarantine"]:
    print(f"\n==================== S3 BUCKET: {bucket} ====================")
    res = s3.list_objects_v2(Bucket=bucket)
    contents = res.get("Contents", [])
    if not contents:
        print("  (empty)")
        continue
    for obj in contents:
        key = obj["Key"]
        size = obj["Size"]
        print(f"  s3://{bucket}/{key}  ({size:,} bytes)")
