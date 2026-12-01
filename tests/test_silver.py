from ravenry.silver import get_orders_silver_tables, validate_order_record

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