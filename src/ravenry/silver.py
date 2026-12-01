from ravenry.clickstream import SKUS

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