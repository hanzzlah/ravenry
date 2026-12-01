import os
import random
from datetime import datetime, timezone
import psycopg
from dotenv import load_dotenv
from faker import Faker

load_dotenv()
fake = Faker()

CLEAN_STATUSES = ["CREATED", "PAID", "PACKED", "SHIPPED", "DELIVERED"]
SKUS = ["RVN-CLOAK-01", "RVN-SWORD-02", "RVN-SCROLL-03", "RVN-RAVEN-04", "RVN-GLASS-05"]

def build_orders() -> list[tuple]:
    rows = []
    for i in range(1, 51):
        rows.append((
            f"ORD-{1000 + i}",
            fake.email(),
            random.choice(SKUS),
            round(random.uniform(15.0, 450.0), 2),
            random.choice(CLEAN_STATUSES),
            datetime.now(timezone.utc),
        ))

    # 5 intentional dirty records
    rows.extend([
        ("ORD-1001", "dup@westeros.io", "RVN-CLOAK-01", 99.00, "PAID", datetime.now(timezone.utc)),
        ("ORD-9001", "bad1@westeros.io", "RVN-SWORD-02", -25.00, "PAID", datetime.now(timezone.utc)),
        ("ORD-9002", "bad2@westeros.io", "RVN-SCROLL-03", 50.00, "UNKNOWN", datetime.now(timezone.utc)),
        ("ORD-9003", None, "RVN-RAVEN-04", 0.00, "CREATED", datetime.now(timezone.utc)),
        ("ORD-9004", "bad4@westeros.io", "RVN-GLASS-05", 120.00, "GLITCHED", datetime.now(timezone.utc)),
    ])
    return rows

def run():
    db_url = os.getenv("SUPABASE_DB_URL")
    if not db_url:
        raise ValueError("SUPABASE_DB_URL environment variable is not set")
    rows = build_orders()

    try:
        with psycopg.connect(db_url) as conn:
            with conn.cursor() as cur:
                with cur.copy(
                    "COPY orders (order_id, customer_email, sku, amount, status, updated_at) FROM STDIN"
                ) as copy:
                    for row in rows:
                        copy.write_row(row)
            conn.commit()
        print(f"Streamed {len(rows)} orders into Supabase via COPY.")
    except psycopg.errors.UndefinedTable:
        print("Error: Table 'orders' does not exist. Run generators/schema.sql in Supabase first.")
    except psycopg.Error as e:
        print(f"Database write failed: {e}")

if __name__ == "__main__":
    run()