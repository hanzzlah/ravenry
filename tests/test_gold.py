from ravenry.gold import (
    classify_customer_tier,
    classify_stock_health,
    classify_warehouse_risk,
    compute_conversion_rate,
    get_gold_tables,
    compute_average_order_value,
    get_funnel_stage_order
)

def test_get_gold_tables(uc_names):
    tables = get_gold_tables(
        uc_names["catalog"], uc_names["silver"], uc_names["gold"]
    )
    assert tables["orders"] == "test_catalog.silver.orders_silver"
    assert tables["clickstream"] == "test_catalog.silver.clickstream_silver"
    assert tables["inventory"] == "test_catalog.silver.inventory_silver"
    assert tables["sku_performance"] == "test_catalog.gold.sku_performance_gold"

def test_classify_stock_health():
    assert classify_stock_health(stock_qty=5, delayed_shipments=0) == "CRITICAL"
    assert classify_stock_health(stock_qty=25, delayed_shipments=1) == "LOW"
    assert classify_stock_health(stock_qty=80, delayed_shipments=6) == "LOW"
    assert classify_stock_health(stock_qty=80, delayed_shipments=2) == "HEALTHY"

def test_compute_conversion_rate():
    assert compute_conversion_rate(orders=5, views=20) == 0.25
    assert compute_conversion_rate(orders=3, views=0) == 0.0

def test_extra_gold_tables(uc_names):
    tables = get_gold_tables(
        uc_names["catalog"], uc_names["silver"], uc_names["gold"]
    )
    assert tables["customer_360"] == "test_catalog.gold.customer_360_gold"
    assert tables["warehouse_risk"] == "test_catalog.gold.warehouse_risk_gold"
    assert tables["dq_quarantine_summary"] == "test_catalog.gold.dq_quarantine_summary_gold"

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

def test_compute_average_order_value():
    assert compute_average_order_value(total_revenue=300.0, order_count=3) == 100.0
    assert compute_average_order_value(total_revenue=0.0, order_count=0) == 0.0

def test_get_funnel_stage_order():
    assert get_funnel_stage_order("page_view") == 1
    assert get_funnel_stage_order("add_to_cart") == 2
    assert get_funnel_stage_order("checkout_start") == 3
    assert get_funnel_stage_order("other") == 99