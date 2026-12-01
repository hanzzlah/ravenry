from ravenry.silver import (
    get_clickstream_silver_tables,
    get_inventory_silver_tables,
    get_orders_silver_tables,
    validate_clickstream_record,
    validate_inventory_record,
    validate_order_record,
)

def test_get_orders_silver_tables():
    tables = get_orders_silver_tables(
        "ravenry_dev", "dev_hanzlahyasir_bronze", "dev_hanzlahyasir_silver"
    )
    assert tables["source"] == "ravenry_dev.dev_hanzlahyasir_bronze.orders_raw"
    assert tables["silver"] == "ravenry_dev.dev_hanzlahyasir_silver.orders_silver"
    assert tables["quarantine"] == "ravenry_dev.dev_hanzlahyasir_silver.orders_quarantine"

def test_validate_order_record():
    valid = {
        "customer_email": "jon@westeros.io",
        "sku": "RVN-SWORD-02",
        "amount": 120.0,
        "status": "PAID",
    }
    assert validate_order_record(valid) is None
    assert validate_order_record({**valid, "customer_email": None}) == "missing_customer_email"
    assert validate_order_record({**valid, "amount": -10.0}) == "non_positive_amount"
    assert validate_order_record({**valid, "status": "UNKNOWN"}) == "invalid_status"
    assert validate_order_record({**valid, "sku": "RVN-FAKE-99"}) == "unknown_sku"

def test_clickstream_tables_and_validation():
    tables = get_clickstream_silver_tables(
        "ravenry_dev", "dev_hanzlahyasir_bronze", "dev_hanzlahyasir_silver"
    )
    assert tables["silver"] == "ravenry_dev.dev_hanzlahyasir_silver.clickstream_silver"
    assert tables["quarantine"] == "ravenry_dev.dev_hanzlahyasir_silver.clickstream_quarantine"

    valid = {"event_id": "e1", "sku": "RVN-CLOAK-01", "event_type": "page_view"}
    assert validate_clickstream_record(valid) is None
    assert validate_clickstream_record({**valid, "event_id": None}) == "malformed_json"
    assert validate_clickstream_record({**valid, "sku": None}) == "invalid_sku"
    assert validate_clickstream_record({**valid, "event_type": "BOT_SCRAPE"}) == "invalid_event_type"

def test_inventory_tables_and_validation():
    tables = get_inventory_silver_tables(
        "ravenry_dev", "dev_hanzlahyasir_bronze", "dev_hanzlahyasir_silver"
    )
    assert tables["silver"] == "ravenry_dev.dev_hanzlahyasir_silver.inventory_silver"
    assert tables["quarantine"] == "ravenry_dev.dev_hanzlahyasir_silver.inventory_quarantine"

    valid = {"sku": "RVN-CLOAK-01", "warehouse": "WH-NORTH", "stock_qty": 10, "delayed_shipments": 1}
    assert validate_inventory_record(valid) is None
    assert validate_inventory_record({**valid, "sku": "RVN-FAKE-99"}) == "unknown_sku"
    assert validate_inventory_record({**valid, "stock_qty": -5}) == "negative_stock"