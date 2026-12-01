from ravenry.bronze import BRONZE_AUDIT_COLS, get_inventory_paths

def test_get_inventory_paths():
    paths = get_inventory_paths("ravenry_dev", "dev_hanzlahyasir_bronze")
    assert paths["source"] == "/Volumes/ravenry_dev/dev_hanzlahyasir_bronze/raw_landing/inventory"
    assert paths["checkpoint"] == "/Volumes/ravenry_dev/dev_hanzlahyasir_bronze/raw_landing/_checkpoints/inventory"
    assert paths["target_table"] == "ravenry_dev.dev_hanzlahyasir_bronze.inventory_raw"

def test_bronze_audit_columns():
    assert BRONZE_AUDIT_COLS == ("_ingested_at", "_source_file")