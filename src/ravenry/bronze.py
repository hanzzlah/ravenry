from urllib.parse import unquote, urlparse

BRONZE_AUDIT_COLS = ("_ingested_at", "_source_file")

def get_inventory_paths(catalog: str, bronze_schema: str) -> dict[str, str]:
    base_volume = f"/Volumes/{catalog}/{bronze_schema}/raw_landing"
    return {
        "source": f"{base_volume}/inventory",
        "checkpoint": f"{base_volume}/_checkpoints/inventory",
        "target_table": f"{catalog}.{bronze_schema}.inventory_raw",
    }

def get_orders_target_table(catalog: str, bronze_schema: str) -> str:
    return f"{catalog}.{bronze_schema}.orders_raw"

def parse_postgres_uri_to_jdbc(uri: str) -> tuple[str, dict[str, str]]:
    parsed = urlparse(uri.strip())
    port = parsed.port or 5432
    dbname = parsed.path.lstrip("/") or "postgres"
    jdbc_url = f"jdbc:postgresql://{parsed.hostname}:{port}/{dbname}"
    props = {
        "user": unquote(parsed.username or ""),
        "password": unquote(parsed.password or ""),
        "driver": "org.postgresql.Driver",
        "sslmode": "require",
    }
    return jdbc_url, props

def ingest_inventory_bronze(spark, catalog: str, bronze_schema: str) -> None:
    from pyspark.sql import functions as F # type:ignore

    paths = get_inventory_paths(catalog, bronze_schema)
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", paths["checkpoint"])
        .option("header", "true")
        .load(paths["source"])
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

    query = (
        df.writeStream.format("delta")
        .option("checkpointLocation", paths["checkpoint"])
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(paths["target_table"])
    )
    query.awaitTermination()

def ingest_orders_bronze(spark, catalog: str, bronze_schema: str, db_uri: str) -> None:
    from pyspark.sql import functions as F # type:ignore

    jdbc_url, props = parse_postgres_uri_to_jdbc(db_uri)
    target_table = get_orders_target_table(catalog, bronze_schema)

    df = (
        spark.read.jdbc(url=jdbc_url, table="public.orders", properties=props)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit("supabase:public.orders"))
    )

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

def get_clickstream_paths(catalog: str, bronze_schema: str) -> dict[str, str]:
    base_volume = f"/Volumes/{catalog}/{bronze_schema}/raw_landing"
    return {
        "checkpoint": f"{base_volume}/_checkpoints/clickstream",
        "target_table": f"{catalog}.{bronze_schema}.clickstream_raw",
    }

def build_kafka_options(
    bootstrap_server: str,
    ca_pem: str,
    service_cert: str,
    service_key: str,
    topic: str = "clickstream",
) -> dict[str, str]:
    return {
        "kafka.bootstrap.servers": bootstrap_server.strip(),
        "subscribe": topic,
        "startingOffsets": "earliest",
        "kafka.security.protocol": "SSL",
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": ca_pem.strip(),
        "kafka.ssl.keystore.type": "PEM",
        "kafka.ssl.keystore.certificate.chain": service_cert.strip(),
        "kafka.ssl.keystore.key": service_key.strip(),
    }

def ingest_clickstream_bronze(
    spark,
    catalog: str,
    bronze_schema: str,
    bootstrap_server: str,
    ca_pem: str,
    service_cert: str,
    service_key: str,
) -> None:
    from pyspark.sql import functions as F # type:ignore

    paths = get_clickstream_paths(catalog, bronze_schema)
    kafka_opts = build_kafka_options(bootstrap_server, ca_pem, service_cert, service_key)

    df = (
        spark.readStream.format("kafka")
        .options(**kafka_opts)
        .load()
        .select(
            F.col("key").cast("string").alias("event_key"),
            F.col("value").cast("string").alias("raw_payload"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_ts"),
        )
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit("aiven:clickstream"))
    )

    query = (
        df.writeStream.format("delta")
        .option("checkpointLocation", paths["checkpoint"])
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(paths["target_table"])
    )
    query.awaitTermination()