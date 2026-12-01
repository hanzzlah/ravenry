from ravenry.gold import (
    classify_customer_tier,
    classify_stock_health,
    classify_warehouse_risk,
    compute_conversion_rate,
    get_gold_tables,
)

def test_get_gold_tables():
    tables = get_gold_tables(
        "ravenry_dev", "dev_hanzlahyasir_silver", "dev_hanzlahyasir_gold"
    )
    assert tables["orders"] == "ravenry_dev.dev_hanzlahyasir_silver.orders_silver"
    assert tables["clickstream"] == "ravenry_dev.dev_hanzlahyasir_silver.clickstream_silver"
    assert tables["inventory"] == "ravenry_dev.dev_hanzlahyasir_silver.inventory_silver"
    assert tables["sku_performance"] == "ravenry_dev.dev_hanzlahyasir_gold.sku_performance_gold"

def test_classify_stock_health():
    assert classify_stock_health(stock_qty=5, delayed_shipments=0) == "CRITICAL"
    assert classify_stock_health(stock_qty=25, delayed_shipments=1) == "LOW"
    assert classify_stock_health(stock_qty=80, delayed_shipments=6) == "LOW"
    assert classify_stock_health(stock_qty=80, delayed_shipments=2) == "HEALTHY"

def test_compute_conversion_rate():
    assert compute_conversion_rate(orders=5, views=20) == 0.25
    assert compute_conversion_rate(orders=3, views=0) == 0.0

def test_extra_gold_tables():
    tables = get_gold_tables(
        "ravenry_dev", "dev_hanzlahyasir_silver", "dev_hanzlahyasir_gold"
    )
    assert tables["customer_360"] == "ravenry_dev.dev_hanzlahyasir_gold.customer_360_gold"
    assert tables["warehouse_risk"] == "ravenry_dev.dev_hanzlahyasir_gold.warehouse_risk_gold"
    assert tables["dq_quarantine_summary"] == "ravenry_dev.dev_hanzlahyasir_gold.dq_quarantine_summary_gold"

def test_classify_customer_tier():
    assert classify_customer_tier(total_spend=250.0, total_orders=1) == "VIP"
    assert classify_customer_tier(total_spend=90.0, total_orders=3) == "VIP"
    assert classify_customer_tier(total_spend=50.0, total_orders=1) == "BUYER"
    assert classify_customer_tier(total_spend=0.0, total_orders=0) == "BROWSER"

def test_classify_warehouse_risk():
    assert classify_warehouse_risk(total_stock=10, delayed_shipments=0) == "HIGH"
    assert classify_warehouse_risk(total_stock=80, delayed_shipments=6) == "HIGH"
    assert classify_warehouse_risk(total_stock=30, delayed_shipments=1) == "MEDIUM"
    assert classify_warehouse_risk(total_stock=80, delayed_shipments=1) == "LOW"