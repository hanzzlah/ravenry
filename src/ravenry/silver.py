from ravenry.clickstream import SKUS, VALID_EVENTS
from ravenry.inventory import WAREHOUSES

VALID_ORDER_STATUSES = ("CREATED", "PAID", "PACKED", "SHIPPED", "DELIVERED")

def get_orders_silver_tables(
    catalog: str, bronze_schema: str, silver_schema: str
) -> dict[str, str]:
    return {
        "source": f"{catalog}.{bronze_schema}.orders_raw",
        "silver": f"{catalog}.{silver_schema}.orders_silver",
        "quarantine": f"{catalog}.{silver_schema}.orders_quarantine",
    }

def validate_order_record(row: dict) -> str | None:
    if not row.get("customer_email"):
        return "missing_customer_email"
    if row.get("amount") is None or float(row["amount"]) <= 0:
        return "non_positive_amount"
    if row.get("status") not in VALID_ORDER_STATUSES:
        return "invalid_status"
    if row.get("sku") not in SKUS:
        return "unknown_sku"
    return None

def process_orders_silver(
    spark, catalog: str, bronze_schema: str, silver_schema: str
) -> None:
    from pyspark.sql import Window # type:ignore
    from pyspark.sql import functions as F # type:ignore

    tables = get_orders_silver_tables(catalog, bronze_schema, silver_schema)
    raw_df = spark.read.table(tables["source"])

    reason_col = (
        F.when(F.col("customer_email").isNull(), F.lit("missing_customer_email"))
        .when(F.col("amount").isNull() | (F.col("amount") <= 0), F.lit("non_positive_amount"))
        .when(~F.col("status").isin(list(VALID_ORDER_STATUSES)), F.lit("invalid_status"))
        .when(~F.col("sku").isin(SKUS), F.lit("unknown_sku"))
    )

    tagged_df = raw_df.withColumn("_quarantine_reason", reason_col)

    # 1. Write invalid rows to quarantine
    quarantine_df = (
        tagged_df.filter(F.col("_quarantine_reason").isNotNull())
        .withColumn("_processed_at", F.current_timestamp())
    )
    (
        quarantine_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["quarantine"])
    )

    # 2. Deduplicate valid rows by order_id (keep latest) and write to silver
    dedup_window = Window.partitionBy("order_id").orderBy(
        F.col("updated_at").desc(), F.col("id").desc()
    )
    silver_df = (
        tagged_df.filter(F.col("_quarantine_reason").isNull())
        .drop("_quarantine_reason")
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
        .withColumn("_processed_at", F.current_timestamp())
    )
    (
        silver_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["silver"])
    )

def get_clickstream_silver_tables(
    catalog: str, bronze_schema: str, silver_schema: str
) -> dict[str, str]:
    return {
        "source": f"{catalog}.{bronze_schema}.clickstream_raw",
        "silver": f"{catalog}.{silver_schema}.clickstream_silver",
        "quarantine": f"{catalog}.{silver_schema}.clickstream_quarantine",
    }

def validate_clickstream_record(row: dict) -> str | None:
    if not row.get("event_id"):
        return "malformed_json"
    if not row.get("sku") or row.get("sku") not in SKUS:
        return "invalid_sku"
    if row.get("event_type") not in VALID_EVENTS:
        return "invalid_event_type"
    return None

def get_inventory_silver_tables(
    catalog: str, bronze_schema: str, silver_schema: str
) -> dict[str, str]:
    return {
        "source": f"{catalog}.{bronze_schema}.inventory_raw",
        "silver": f"{catalog}.{silver_schema}.inventory_silver",
        "quarantine": f"{catalog}.{silver_schema}.inventory_quarantine",
    }

def validate_inventory_record(row: dict) -> str | None:
    if row.get("sku") not in SKUS:
        return "unknown_sku"
    if row.get("warehouse") not in WAREHOUSES:
        return "unknown_warehouse"
    if row.get("stock_qty") is None or int(row["stock_qty"]) < 0:
        return "negative_stock"
    if row.get("delayed_shipments") is None or int(row["delayed_shipments"]) < 0:
        return "invalid_delays"
    return None

def process_clickstream_silver(
    spark, catalog: str, bronze_schema: str, silver_schema: str
) -> None:
    from pyspark.sql import Window # type:ignore
    from pyspark.sql import functions as F # type:ignore
    from pyspark.sql import types as T # type:ignore

    tables = get_clickstream_silver_tables(catalog, bronze_schema, silver_schema)
    payload_schema = T.StructType([
        T.StructField("event_id", T.StringType()),
        T.StructField("session_id", T.StringType()),
        T.StructField("user_email", T.StringType()),
        T.StructField("sku", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("event_ts", T.StringType()),
    ])

    parsed_df = (
        spark.read.table(tables["source"])
        .withColumn("data", F.from_json(F.col("raw_payload"), payload_schema))
        .select("data.*", "raw_payload", "kafka_ts", "_ingested_at", "_source_file")
    )

    reason_col = (
        F.when(F.col("event_id").isNull(), F.lit("malformed_json"))
        .when(F.col("sku").isNull() | ~F.col("sku").isin(SKUS), F.lit("invalid_sku"))
        .when(~F.col("event_type").isin(list(VALID_EVENTS)), F.lit("invalid_event_type"))
    )
    tagged_df = parsed_df.withColumn("_quarantine_reason", reason_col)

    (
        tagged_df.filter(F.col("_quarantine_reason").isNotNull())
        .withColumn("_processed_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["quarantine"])
    )

    dedup_window = Window.partitionBy("event_id").orderBy(F.col("kafka_ts").asc())
    (
        tagged_df.filter(F.col("_quarantine_reason").isNull())
        .drop("_quarantine_reason", "raw_payload")
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
        .withColumn("_processed_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["silver"])
    )

def process_inventory_silver(
    spark, catalog: str, bronze_schema: str, silver_schema: str
) -> None:
    from pyspark.sql import Window # type:ignore
    from pyspark.sql import functions as F # type:ignore

    tables = get_inventory_silver_tables(catalog, bronze_schema, silver_schema)
    cast_df = (
        spark.read.table(tables["source"])
        .withColumn("stock_qty", F.col("stock_qty").cast("int"))
        .withColumn("delayed_shipments", F.col("delayed_shipments").cast("int"))
    )

    reason_col = (
        F.when(~F.col("sku").isin(SKUS), F.lit("unknown_sku"))
        .when(~F.col("warehouse").isin(WAREHOUSES), F.lit("unknown_warehouse"))
        .when(F.col("stock_qty").isNull() | (F.col("stock_qty") < 0), F.lit("negative_stock"))
        .when(F.col("delayed_shipments").isNull() | (F.col("delayed_shipments") < 0), F.lit("invalid_delays"))
    )
    tagged_df = cast_df.withColumn("_quarantine_reason", reason_col)

    (
        tagged_df.filter(F.col("_quarantine_reason").isNotNull())
        .withColumn("_processed_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["quarantine"])
    )

    dedup_window = Window.partitionBy("sku", "warehouse").orderBy(
        F.col("snapshot_ts").desc(), F.col("_ingested_at").desc()
    )
    (
        tagged_df.filter(F.col("_quarantine_reason").isNull())
        .drop("_quarantine_reason")
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
        .withColumn("_processed_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["silver"])
    )