import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from generators.generate_orders import run as run_orders
from generators.generate_clickstream import run as run_clickstream
from generators.upload_inventory import run as run_inventory

def run_all(days_back: int = 7):
    print("--- 1/3 Seeding Orders (Supabase) ---")
    run_orders(days_back=days_back)

    print("\n--- 2/3 Seeding Clickstream (Aiven Kafka) ---")
    run_clickstream()

    print("\n--- 3/3 Uploading Inventory (Databricks Volume) ---")
    run_inventory()

    print("\nAll 3 data sources seeded successfully.")

if __name__ == "__main__":
    run_all()