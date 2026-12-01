import random
from datetime import datetime, timezone
from ravenry.clickstream import SKUS

WAREHOUSES = ["WH-NORTH", "WH-KINGSLANDING", "WH-OLDTOWN"]

def build_inventory_rows() -> list[dict]:
    now = datetime.now(timezone.utc).isoformat()
    rows = []

    for sku in SKUS:
        rows.append({
            "sku": sku,
            "warehouse": random.choice(WAREHOUSES),
            "stock_qty": random.randint(0, 120),
            "delayed_shipments": random.randint(0, 8),
            "snapshot_ts": now,
        })

    # 2 intentional dirty records for Bronze/Silver quality checks
    rows.extend([
        {
            "sku": "RVN-CLOAK-01",
            "warehouse": "WH-NORTH",
            "stock_qty": -15,  # Invalid negative stock
            "delayed_shipments": 2,
            "snapshot_ts": now,
        },
        {
            "sku": "RVN-FAKE-99",  # Unknown SKU
            "warehouse": "WH-OLDTOWN",
            "stock_qty": 40,
            "delayed_shipments": 0,
            "snapshot_ts": now,
        },
    ])
    return rows