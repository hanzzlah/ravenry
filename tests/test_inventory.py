from ravenry.clickstream import SKUS
from ravenry.inventory import build_inventory_rows

def test_inventory_rows():
    rows = build_inventory_rows()
    assert len(rows) == len(SKUS) + 2  # 5 valid SKUs + 2 dirty records
    clean = rows[:len(SKUS)]
    dirty = rows[len(SKUS):]

    assert all(r["sku"] in SKUS and r["stock_qty"] >= 0 for r in clean)
    assert any(r["stock_qty"] < 0 or r["sku"] not in SKUS for r in dirty)