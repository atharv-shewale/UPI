import io
import os
import random
import sys
from datetime import datetime, timedelta, timezone
from faker import Faker
import psycopg2
from psycopg2.extras import execute_values
from src.utils.db import get_oltp_connection
from src.utils.logger import get_logger

logger = get_logger("seeder")

CITIES = [
    "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune",
    "Chennai", "Ahmedabad", "Kolkata", "Jaipur", "Lucknow",
    "Chandigarh", "Indore", "Kochi", "Coimbatore", "Surat"
]

MERCHANT_NAMES = [
    ("Reliance Retail", "GROCERY"),
    ("BigBasket", "GROCERY"),
    ("Blinkit", "GROCERY"),
    ("Zepto", "GROCERY"),
    ("DMart", "GROCERY"),
    ("Swiggy", "FOOD_DINING"),
    ("Zomato", "FOOD_DINING"),
    ("Chai Point", "FOOD_DINING"),
    ("Starbucks India", "FOOD_DINING"),
    ("McDonald's India", "FOOD_DINING"),
    ("Apollo Pharmacy", "HEALTHCARE"),
    ("MedPlus", "HEALTHCARE"),
    ("1mg", "HEALTHCARE"),
    ("Croma Electronics", "ELECTRONICS"),
    ("Vijay Sales", "ELECTRONICS"),
    ("Reliance Digital", "ELECTRONICS"),
    ("Uber India", "TRAVEL"),
    ("Ola Cabs", "TRAVEL"),
    ("MakeMyTrip", "TRAVEL"),
    ("IRCTC UPI", "TRAVEL"),
    ("BookMyShow", "ENTERTAINMENT"),
    ("PVR Cinemas", "ENTERTAINMENT"),
    ("Netflix India", "ENTERTAINMENT"),
    ("BESCOM Electricity", "UTILITIES"),
    ("Tata Power", "UTILITIES"),
    ("Airtel Recharges", "UTILITIES"),
    ("Jio Infocomm", "UTILITIES"),
    ("Zara India", "RETAIL"),
    ("H&M India", "RETAIL"),
    ("Decathlon", "RETAIL"),
]

UPI_HANDLES = ["okhdfcbank", "oksbi", "okaxis", "okicici", "paytm", "apl", "ybl", "upi"]

def seed_database():
    seed = int(os.getenv("SEED_RANDOM_SEED", "42"))
    num_users = int(os.getenv("SEED_USERS", "50000"))
    num_merchants = int(os.getenv("SEED_MERCHANTS", "500"))
    num_txns = int(os.getenv("SEED_TXNS", "500000"))
    days = int(os.getenv("SEED_DAYS", "30"))
    fail_pct = float(os.getenv("SEED_FAIL_PCT", "0.03"))

    random.seed(seed)
    fake = Faker("en_IN")
    Faker.seed(seed)

    logger.info(
        f"Starting database seed: {num_users} users, {num_merchants} merchants, "
        f"{num_txns} transactions across {days} days with random_seed={seed}..."
    )

    conn = get_oltp_connection()
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            # 1. Check if tables exist, create if not
            cur.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id VARCHAR(64) PRIMARY KEY,
                name VARCHAR(128) NOT NULL,
                phone VARCHAR(32) NOT NULL,
                upi_id VARCHAR(128) NOT NULL UNIQUE,
                city VARCHAR(64) NOT NULL,
                kyc_status VARCHAR(20) NOT NULL CHECK (kyc_status IN ('VERIFIED', 'PENDING', 'REJECTED')),
                created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS merchants (
                merchant_id VARCHAR(64) PRIMARY KEY,
                name VARCHAR(128) NOT NULL,
                category VARCHAR(64) NOT NULL,
                city VARCHAR(64) NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS transactions (
                txn_id VARCHAR(64) PRIMARY KEY,
                user_id VARCHAR(64) NOT NULL REFERENCES users(user_id),
                merchant_id VARCHAR(64) NOT NULL REFERENCES merchants(merchant_id),
                amount NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
                currency VARCHAR(10) NOT NULL DEFAULT 'INR',
                status VARCHAR(20) NOT NULL CHECK (status IN ('SUCCESS', 'FAILED', 'PENDING')),
                payment_method VARCHAR(20) NOT NULL CHECK (payment_method IN ('UPI', 'CARD')),
                created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            """)
            conn.commit()

            # Clean existing records for reproducible fresh run
            cur.execute("TRUNCATE TABLE transactions CASCADE;")
            cur.execute("TRUNCATE TABLE users CASCADE;")
            cur.execute("TRUNCATE TABLE merchants CASCADE;")
            conn.commit()

            # 2. Seed Merchants
            logger.info(f"Generating and inserting {num_merchants} merchants...")
            merchant_ids = [f"mer_{i+1:05d}" for i in range(num_merchants)]
            merchant_rows = []
            now_utc = datetime.now(timezone.utc)
            for m_id in merchant_ids:
                base_name, category = random.choice(MERCHANT_NAMES)
                suffix = f" {fake.last_name()}" if random.random() < 0.4 else f" Store {random.randint(1, 100)}"
                m_name = f"{base_name}{suffix}"[:128]
                m_city = random.choice(CITIES)
                m_created = now_utc - timedelta(days=random.randint(45, 120))
                merchant_rows.append((m_id, m_name, category, m_city, m_created))

            execute_values(
                cur,
                "INSERT INTO merchants (merchant_id, name, category, city, created_at) VALUES %s",
                merchant_rows,
                page_size=2000
            )
            conn.commit()
            logger.info("Merchants seeded successfully.")

            # 3. Seed Users
            logger.info(f"Generating and inserting {num_users} users in batches...")
            user_ids = [f"usr_{i+1:06d}" for i in range(num_users)]
            batch_size = 10000
            user_rows = []

            for i, u_id in enumerate(user_ids):
                name = fake.name()
                clean_name = "".join(filter(str.isalnum, name.lower()))[:12]
                phone = f"+91-{random.randint(60000, 99999)}-{random.randint(10000, 99999)}"
                handle = random.choice(UPI_HANDLES)
                upi_id = f"{clean_name}{i+1}@{handle}"
                city = random.choice(CITIES)
                kyc_status = random.choices(["VERIFIED", "PENDING", "REJECTED"], weights=[0.85, 0.10, 0.05])[0]
                created_at = now_utc - timedelta(days=random.randint(35, 90))
                updated_at = created_at + timedelta(days=random.randint(0, 15))

                user_rows.append((u_id, name, phone, upi_id, city, kyc_status, created_at, updated_at))

                if len(user_rows) >= batch_size:
                    execute_values(
                        cur,
                        """INSERT INTO users (user_id, name, phone, upi_id, city, kyc_status, created_at, updated_at)
                           VALUES %s""",
                        user_rows,
                        page_size=5000
                    )
                    conn.commit()
                    user_rows = []
                    logger.info(f"Inserted {i+1}/{num_users} users...")

            if user_rows:
                execute_values(
                    cur,
                    """INSERT INTO users (user_id, name, phone, upi_id, city, kyc_status, created_at, updated_at)
                       VALUES %s""",
                    user_rows,
                    page_size=5000
                )
                conn.commit()
            logger.info("Users seeded successfully.")

            # 4. Seed Transactions
            logger.info(f"Generating and inserting {num_txns} transactions across {days} days...")
            # We distribute transactions across the last `days` days up to now_utc
            start_window = now_utc - timedelta(days=days)
            total_seconds = int((now_utc - start_window).total_seconds())

            # Status weights: ~3% FAILED, ~2% PENDING, ~95% SUCCESS
            success_pct = 1.0 - fail_pct - 0.02
            statuses = ["SUCCESS", "FAILED", "PENDING"]
            status_weights = [success_pct, fail_pct, 0.02]

            txn_batch = []
            for i in range(num_txns):
                t_id = f"txn_{i+1:08d}"
                u_id = random.choice(user_ids)
                m_id = random.choice(merchant_ids)

                # Amount: realistic skewed distribution
                if random.random() < 0.70:
                    amount = round(random.uniform(10.0, 850.0), 2)
                elif random.random() < 0.95:
                    amount = round(random.uniform(850.0, 5000.0), 2)
                else:
                    amount = round(random.uniform(5000.0, 25000.0), 2)

                status = random.choices(statuses, weights=status_weights)[0]
                payment_method = random.choices(["UPI", "CARD"], weights=[0.92, 0.08])[0]

                # Random timestamp in the window
                offset = random.randint(0, total_seconds)
                created_at = start_window + timedelta(seconds=offset)
                updated_at = created_at + timedelta(seconds=random.randint(1, 180))

                txn_batch.append((t_id, u_id, m_id, amount, "INR", status, payment_method, created_at, updated_at))

                if len(txn_batch) >= 10000:
                    execute_values(
                        cur,
                        """INSERT INTO transactions
                           (txn_id, user_id, merchant_id, amount, currency, status, payment_method, created_at, updated_at)
                           VALUES %s""",
                        txn_batch,
                        page_size=5000
                    )
                    conn.commit()
                    txn_batch = []
                    if (i + 1) % 50000 == 0:
                        logger.info(f"Inserted {i+1}/{num_txns} transactions...")

            if txn_batch:
                execute_values(
                    cur,
                    """INSERT INTO transactions
                       (txn_id, user_id, merchant_id, amount, currency, status, payment_method, created_at, updated_at)
                       VALUES %s""",
                    txn_batch,
                    page_size=5000
                )
                conn.commit()

            # Create/ensure indexes
            logger.info("Verifying and building OLTP indexes...")
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_users_phone ON users(phone);
                CREATE INDEX IF NOT EXISTS idx_users_updated_at ON users(updated_at);
                CREATE INDEX IF NOT EXISTS idx_merchants_category ON merchants(category);
                CREATE INDEX IF NOT EXISTS idx_merchants_city ON merchants(city);
                CREATE INDEX IF NOT EXISTS idx_transactions_user_id ON transactions(user_id);
                CREATE INDEX IF NOT EXISTS idx_transactions_merchant_id ON transactions(merchant_id);
                CREATE INDEX IF NOT EXISTS idx_transactions_created_at ON transactions(created_at);
                CREATE INDEX IF NOT EXISTS idx_transactions_updated_at ON transactions(updated_at);
                CREATE INDEX IF NOT EXISTS idx_transactions_status ON transactions(status);
            """)
            conn.commit()

            # Output table counts
            cur.execute("SELECT COUNT(*) FROM users;")
            u_count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM merchants;")
            m_count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM transactions;")
            t_count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM transactions WHERE status = 'FAILED';")
            f_count = cur.fetchone()[0]

            logger.info("================ SEEDING COMPLETE ================")
            logger.info(f"Users table count:        {u_count}")
            logger.info(f"Merchants table count:    {m_count}")
            logger.info(f"Transactions table count: {t_count}")
            logger.info(f"Failed transactions count: {f_count} ({(f_count/t_count)*100:.2f}%)")
            logger.info("==================================================")

    except Exception as e:
        conn.rollback()
        logger.error(f"Seeding failed: {e}", exc_info=True)
        raise
    finally:
        conn.close()

if __name__ == "__main__":
    seed_database()
