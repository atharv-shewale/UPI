from datetime import datetime, timezone
import pandas as pd
import pytest
from src.dq_raw import validate_raw_dataframe

def make_sample_df():
    return pd.DataFrame({
        "txn_id": ["t1", "t2", "t3"],
        "user_id": ["u1", "u2", "u3"],
        "merchant_id": ["m1", "m2", "m3"],
        "amount": [150.00, 450.50, 20.00],
        "currency": ["INR", "INR", "INR"],
        "status": ["SUCCESS", "SUCCESS", "FAILED"],
        "payment_method": ["UPI", "UPI", "CARD"],
        "created_at": [
            datetime(2026, 9, 1, 10, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 9, 1, 12, 30, 0, tzinfo=timezone.utc),
            datetime(2026, 9, 1, 23, 15, 0, tzinfo=timezone.utc),
        ],
        "updated_at": [
            datetime(2026, 9, 1, 10, 0, 30, tzinfo=timezone.utc),
            datetime(2026, 9, 1, 12, 30, 45, tzinfo=timezone.utc),
            datetime(2026, 9, 1, 23, 15, 10, tzinfo=timezone.utc),
        ],
    })

def test_dq_raw_valid_dataframe():
    df = make_sample_df()
    w_start = datetime(2026, 9, 1, 0, 0, 0, tzinfo=timezone.utc)
    w_end = datetime(2026, 9, 2, 0, 0, 0, tzinfo=timezone.utc)

    is_valid, failures, bad_rows, metrics = validate_raw_dataframe(
        df_raw=df,
        source_count=3,
        window_start=w_start,
        window_end=w_end,
    )

    assert is_valid is True
    assert len(failures) == 0
    assert len(bad_rows) == 0
    assert metrics["null_count"] == 0
    assert metrics["duplicate_count"] == 0
    assert metrics["invalid_amount_count"] == 0
    assert metrics["freshness_valid"] is True

def test_dq_raw_row_count_mismatch():
    df = make_sample_df()
    is_valid, failures, _, _ = validate_raw_dataframe(df_raw=df, source_count=5)
    assert is_valid is False
    assert any("Row count mismatch" in f for f in failures)

def test_dq_raw_null_keys_detected():
    df = make_sample_df()
    # Inject null in txn_id for first row
    df.loc[0, "txn_id"] = None
    is_valid, failures, bad_rows, metrics = validate_raw_dataframe(df_raw=df, source_count=3)

    assert is_valid is False
    assert metrics["null_count"] == 1
    assert any("NULL in key columns" in f for f in failures)
    assert len(bad_rows) == 1
    assert bad_rows.iloc[0]["quarantine_reason"] == "NULL_KEY_COLUMN"

def test_dq_raw_duplicate_txn_id():
    df = make_sample_df()
    # Inject duplicate txn_id
    df.loc[1, "txn_id"] = "t1"
    is_valid, failures, bad_rows, metrics = validate_raw_dataframe(df_raw=df, source_count=3)

    assert is_valid is False
    assert metrics["duplicate_count"] == 2
    assert any("duplicate txn_id" in f for f in failures)
    assert len(bad_rows) == 2

def test_dq_raw_non_positive_amount():
    df = make_sample_df()
    # Inject negative and zero amounts
    df.loc[0, "amount"] = -10.0
    df.loc[1, "amount"] = 0.0
    is_valid, failures, bad_rows, metrics = validate_raw_dataframe(df_raw=df, source_count=3)

    assert is_valid is False
    assert metrics["invalid_amount_count"] == 2
    assert any("non-positive amount" in f for f in failures)
    assert len(bad_rows) == 2

def test_dq_raw_freshness_boundary_breach():
    df = make_sample_df()
    # Inject an out-of-bounds timestamp (previous day)
    df.loc[0, "created_at"] = datetime(2026, 8, 31, 23, 59, 59, tzinfo=timezone.utc)
    w_start = datetime(2026, 9, 1, 0, 0, 0, tzinfo=timezone.utc)
    w_end = datetime(2026, 9, 2, 0, 0, 0, tzinfo=timezone.utc)

    is_valid, failures, _, metrics = validate_raw_dataframe(
        df_raw=df,
        source_count=3,
        window_start=w_start,
        window_end=w_end,
    )

    assert is_valid is False
    assert metrics["freshness_valid"] is False
    assert any("freshness boundary breach" in f for f in failures)
