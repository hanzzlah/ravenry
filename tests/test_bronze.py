from ravenry.bronze import (
    BRONZE_AUDIT_COLS,
    build_kafka_options,
    get_clickstream_paths,
    get_inventory_paths,
    get_orders_target_table,
    parse_postgres_uri_to_jdbc,
)

def test_get_inventory_paths(uc_names):
    paths = get_inventory_paths(uc_names["catalog"], uc_names["bronze"])
    assert paths["source"] == "/Volumes/test_catalog/bronze/raw_landing/inventory"
    assert paths["checkpoint"] == "/Volumes/test_catalog/bronze/raw_landing/_checkpoints/inventory"
    assert paths["target_table"] == "test_catalog.bronze.inventory_raw"

def test_bronze_audit_columns():
    assert BRONZE_AUDIT_COLS == ("_ingested_at", "_source_file")

def test_get_orders_target_table(uc_names):
    assert get_orders_target_table(uc_names["catalog"], uc_names["bronze"]) == "test_catalog.bronze.orders_raw"

def test_parse_postgres_uri_to_jdbc():
    uri = "postgresql://postgres.proj123:my%40pass@aws-0-ap-south-1.pooler.supabase.com:5432/postgres"
    jdbc_url, props = parse_postgres_uri_to_jdbc(uri)
    assert jdbc_url == "jdbc:postgresql://aws-0-ap-south-1.pooler.supabase.com:5432/postgres"
    assert props["user"] == "postgres.proj123"
    assert props["password"] == "my@pass"
    assert props["sslmode"] == "require"

def test_get_clickstream_paths(uc_names):
    paths = get_clickstream_paths(uc_names["catalog"], uc_names["bronze"])
    assert paths["checkpoint"] == "/Volumes/test_catalog/bronze/raw_landing/_checkpoints/clickstream"
    assert paths["target_table"] == "test_catalog.bronze.clickstream_raw"

def test_build_kafka_options():
    opts = build_kafka_options("broker:9092", "CA_CERT\n", "CLIENT_CERT\n", "CLIENT_KEY\n")
    assert opts["kafka.bootstrap.servers"] == "broker:9092"
    assert opts["subscribe"] == "clickstream"
    assert opts["kafka.security.protocol"] == "SSL"
    assert opts["kafka.ssl.truststore.type"] == "PEM"
    assert opts["kafka.ssl.truststore.certificates"] == "CA_CERT"
    assert opts["kafka.ssl.keystore.type"] == "PEM"
    assert opts["kafka.ssl.keystore.certificate.chain"] == "CLIENT_CERT"
    assert opts["kafka.ssl.keystore.key"] == "CLIENT_KEY"