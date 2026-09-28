import os
import re
import pytest
from src.utils.db import get_oltp_connection
from src.utils.s3 import read_parquet_s3

def test_no_raw_pii_in_curated_data():
    """
    PII Enforcement Test:
    Ensures that no Personally Identifiable Information (PII) leaks into the curated layer:
    1. 'name' column is completely absent.
    2. 'phone' numbers are strictly masked (+91-XXXXX-XXXXX).
    3. 'upi_id' is irreversible SHA-256 hash (64 hex characters, no '@' handles).
    4. Plaintext raw names, unmasked phones, and raw UPI handles from OLTP are NOT present.
    """
    curated_bucket = os.getenv("S3_BUCKET_CURATED", "curated")
    target_dt = "2026-09-01"

    df_fact = read_parquet_s3(curated_bucket, f"fact_transactions/dt={target_dt}/")
    assert not df_fact.empty, f"Curated fact table is empty for dt={target_dt}"

    # 1. Structural Schema Check: 'name' column must not exist
    assert "name" not in df_fact.columns, "Found raw 'name' column in curated schema!"

    # 2. Masked Phone Format Check
    assert "phone_masked" in df_fact.columns, "Missing 'phone_masked' column"
    for phone in df_fact["phone_masked"].dropna().head(100):
        assert "XXXXX" in str(phone), f"Phone number not masked properly: {phone}"
        assert re.match(r"^\+91-XXXXX-\d{5}$", str(phone)), f"Phone does not match expected masked pattern: {phone}"

    # 3. UPI ID Hash Check
    assert "upi_id_hash" in df_fact.columns, "Missing 'upi_id_hash' column"
    for h in df_fact["upi_id_hash"].dropna().head(100):
        h_str = str(h)
        assert len(h_str) == 64, f"UPI ID hash length is not 64 chars: {h_str}"
        assert "@" not in h_str, f"Found unhashed '@' in UPI ID hash: {h_str}"
        assert re.match(r"^[0-9a-f]{64}$", h_str), f"UPI ID hash is not a valid hex string: {h_str}"

    # 4. Cross-Reference against OLTP Source
    conn = get_oltp_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT name, phone, upi_id FROM users LIMIT 50;")
            raw_users = cur.fetchall()
    finally:
        conn.close()

    fact_content_str = df_fact.to_string()
    for raw_name, raw_phone, raw_upi in raw_users:
        assert raw_name not in fact_content_str, f"Raw user name '{raw_name}' detected in curated fact text!"
        assert raw_phone not in fact_content_str, f"Raw phone '{raw_phone}' detected in curated fact text!"
        assert raw_upi not in fact_content_str, f"Raw UPI ID '{raw_upi}' detected in curated fact text!"
