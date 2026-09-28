import os
import psycopg2
from psycopg2.extras import RealDictCursor

def get_oltp_connection():
    host = os.getenv("OLTP_DB_HOST", "localhost")
    port = int(os.getenv("OLTP_DB_PORT", "5432"))
    dbname = os.getenv("OLTP_DB_NAME", "upi_oltp")
    user = os.getenv("OLTP_DB_USER", "postgres")
    password = os.getenv("OLTP_DB_PASSWORD", "postgres_password")

    return psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        connect_timeout=10,
    )

def execute_query(query: str, params: tuple = None):
    conn = get_oltp_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query, params)
            if cur.description:
                return cur.fetchall()
            conn.commit()
            return []
    finally:
        conn.close()
