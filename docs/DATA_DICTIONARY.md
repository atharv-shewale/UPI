# UPI Transaction Lakehouse Data Dictionary

This document details every table, view, column, data type, and business definition across the OLTP source, the S3 Data Lakehouse (raw & curated layers), and the OLAP query layer.

---

## 1. OLTP Source Layer (PostgreSQL - Database: `upi_oltp`)

### Table: `users`
Captures registered UPI application users and their KYC verification state.

| Column | Data Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `user_id` | `VARCHAR(64)` | PRIMARY KEY | Unique identifier for the UPI user (`usr_000001`). |
| `name` | `VARCHAR(128)` | NOT NULL | Full name of the user (**PII**). |
| `phone` | `VARCHAR(32)` | NOT NULL | Registered mobile phone number (**PII**). |
| `upi_id` | `VARCHAR(128)` | NOT NULL, UNIQUE | Virtual Payment Address (VPA) e.g., `user@okhdfcbank` (**PII**). |
| `city` | `VARCHAR(64)` | NOT NULL | Residential city of the user. |
| `kyc_status` | `VARCHAR(20)` | NOT NULL, CHECK | Status: `VERIFIED`, `PENDING`, `REJECTED`. |
| `created_at`| `TIMESTAMPTZ` | NOT NULL | User account registration timestamp (UTC). |
| `updated_at`| `TIMESTAMPTZ` | NOT NULL | Timestamp of last user profile or KYC update (UTC). |

### Table: `merchants`
Entities accepting UPI payments.

| Column | Data Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `merchant_id` | `VARCHAR(64)` | PRIMARY KEY | Unique identifier for merchant (`mer_00001`). |
| `name` | `VARCHAR(128)` | NOT NULL | Registered commercial enterprise name. |
| `category` | `VARCHAR(64)` | NOT NULL | Category: `GROCERY`, `FOOD_DINING`, `TRAVEL`, `ELECTRONICS`, etc. |
| `city` | `VARCHAR(64)` | NOT NULL | Primary operating city. |
| `created_at`| `TIMESTAMPTZ` | NOT NULL | Onboarding timestamp (UTC). |

### Table: `transactions`
High-volume transactional log of payment events.

| Column | Data Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `txn_id` | `VARCHAR(64)` | PRIMARY KEY | Unique financial transaction identifier (`txn_00000001`). |
| `user_id` | `VARCHAR(64)` | NOT NULL, FK | Reference to `users(user_id)`. |
| `merchant_id` | `VARCHAR(64)` | NOT NULL, FK | Reference to `merchants(merchant_id)`. |
| `amount` | `NUMERIC(12, 2)` | NOT NULL, CHECK >= 0 | Transaction settlement value in currency unit. |
| `currency` | `VARCHAR(10)` | NOT NULL, DEFAULT 'INR' | Three-letter currency ISO code. |
| `status` | `VARCHAR(20)` | NOT NULL, CHECK | Settlement state: `SUCCESS`, `FAILED`, `PENDING`. |
| `payment_method` | `VARCHAR(20)` | NOT NULL, CHECK | `UPI` or `CARD`. |
| `created_at`| `TIMESTAMPTZ` | NOT NULL | Timestamp transaction was initiated (UTC). |
| `updated_at`| `TIMESTAMPTZ` | NOT NULL | Timestamp transaction reached terminal state (UTC). |

---

## 2. Lakehouse Raw Layer (MinIO Bucket: `raw`)

### Path: `s3://raw/transactions/dt=YYYY-MM-DD/`
Raw snapshot of transactions initiated in the 24-hour UTC window for date `dt`.
- **Format:** Apache Parquet with Snappy compression.
- **Partition Scheme:** `dt=YYYY-MM-DD` (Date of extraction interval).
- **Columns:** Direct mirror of OLTP `transactions` columns (`txn_id`, `user_id`, `merchant_id`, `amount`, `currency`, `status`, `payment_method`, `created_at`, `updated_at`).

### Path: `s3://raw/users/snapshot_dt=YYYY-MM-DD/`
Daily full snapshot of the OLTP `users` table for point-in-time dimension joining.

### Path: `s3://raw/merchants/snapshot_dt=YYYY-MM-DD/`
Daily full snapshot of the OLTP `merchants` table.

---

## 3. Lakehouse Quarantine Layer (MinIO Bucket: `quarantine`)

### Path: `s3://quarantine/transactions/dt=YYYY-MM-DD/`
Invalid or anomalous records intercepted by Data Quality (DQ) gates.
- **Additional Audit Columns:**
  - `quarantine_reason`: Reason for rejection (e.g. `NULL_KEY_COLUMN`, `DUPLICATE_TXN_ID`, `NON_POSITIVE_AMOUNT`, `FRESHNESS_BREACH`).
  - `quarantined_at`: Timestamp (UTC) when the record was rejected.
  - `meta_dag_id`, `meta_task_id`, `meta_run_id`: Pipeline execution lineage context.

---

## 4. Lakehouse Curated Layer (MinIO Bucket: `curated`)

### Table: `fact_transactions`
Denormalized, PII-sanitized transaction fact table.

| Column | Data Type | Description | PII Protection |
| :--- | :--- | :--- | :--- |
| `txn_id` | `VARCHAR` | Unique transaction ID. | None |
| `user_id` | `VARCHAR` | Pseudonymous user identifier. | Retained |
| `phone_masked`| `VARCHAR` | Masked phone number (e.g., `+91-XXXXX-43210`). | **Masked** |
| `upi_id_hash` | `VARCHAR` | Irreversible SHA-256 hash of raw UPI VPA. | **Hashed** |
| `user_city` | `VARCHAR` | City of user residence. | None |
| `user_kyc_status` | `VARCHAR` | KYC status of user at extraction time. | None |
| `merchant_id` | `VARCHAR` | Merchant ID. | None |
| `merchant_name` | `VARCHAR` | Merchant commercial name. | None (Business entity) |
| `merchant_category` | `VARCHAR` | Industry category. | None |
| `merchant_city` | `VARCHAR` | Merchant operating city. | None |
| `amount` | `DOUBLE` | Transaction monetary value in INR. | None |
| `currency` | `VARCHAR` | Currency code (`INR`). | None |
| `status` | `VARCHAR` | `SUCCESS`, `FAILED`, `PENDING`. | None |
| `payment_method`| `VARCHAR` | `UPI` or `CARD`. | None |
| `created_at` | `TIMESTAMP` | Initiation timestamp. | None |
| `updated_at` | `TIMESTAMP` | Completion timestamp. | None |
| `dt` | `VARCHAR` | **Partition Key:** Calendar date (`YYYY-MM-DD`). | Partition column |

### Table: `daily_merchant_summary`
Pre-aggregated merchant settlement performance and failure metrics.

| Column | Data Type | Description |
| :--- | :--- | :--- |
| `dt` | `VARCHAR` | Partition date (`YYYY-MM-DD`). |
| `merchant_id` | `VARCHAR` | Unique merchant ID. |
| `merchant_name` | `VARCHAR` | Merchant business name. |
| `merchant_category` | `VARCHAR` | Merchant category. |
| `total_txns` | `BIGINT` | Total transactions attempted. |
| `successful_txns` | `BIGINT` | Count of successful transactions. |
| `failed_txns` | `BIGINT` | Count of failed transactions. |
| `success_rate` | `DOUBLE` | Ratio: `successful_txns / total_txns`. |
| `total_amount` | `DOUBLE` | Total settled transaction volume in INR. |
| `avg_ticket_size` | `DOUBLE` | Average transaction amount in INR. |

### Table: `user_running_spend`
User spending patterns calculated via PySpark window functions.

| Column | Data Type | Description |
| :--- | :--- | :--- |
| `user_id` | `VARCHAR` | Pseudonymous user ID. |
| `dt` | `VARCHAR` | Partition date (`YYYY-MM-DD`). |
| `daily_spend` | `DOUBLE` | Total spent on date `dt` in INR. |
| `running_total_spend` | `DOUBLE` | Cumulative spend across all days up to `dt`. |
| `rolling_7d_spend` | `DOUBLE` | 7-day rolling spend window (`ROWS BETWEEN 6 PRECEDING AND CURRENT ROW`). |
| `prev_day_spend` | `DOUBLE` | Spend from previous active day (via `LAG()`). |
| `dod_spend_change` | `DOUBLE` | Day-over-day spend difference (`daily_spend - prev_day_spend`). |

### Table: `top_merchants_by_category`
Top 10 merchants per industry category per day using ranking window functions.

| Column | Data Type | Description |
| :--- | :--- | :--- |
| `dt` | `VARCHAR` | Partition date (`YYYY-MM-DD`). |
| `merchant_category` | `VARCHAR` | Industry vertical. |
| `merchant_id` | `VARCHAR` | Merchant ID. |
| `merchant_name` | `VARCHAR` | Merchant Name. |
| `total_amount` | `DOUBLE` | Settled revenue for the day. |
| `category_rank` | `INT` | Dense rank within category by daily revenue. |

---

## 5. Query Layer Views (Trino / DuckDB)

- `v_daily_success_rate`: Daily UPI network transaction throughput, failure counts, and success percentages.
- `v_top_merchants`: Top ranked merchants per vertical per day.
- `v_user_spend_summary`: User financial behavior summary with moving averages and cumulative trends.
