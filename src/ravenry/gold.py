from ravenry.clickstream import SKUS

def get_gold_tables(
    catalog: str, silver_schema: str, gold_schema: str
) -> dict[str, str]:
    return {
        "orders": f"{catalog}.{silver_schema}.orders_silver",
        "clickstream": f"{catalog}.{silver_schema}.clickstream_silver",
        "inventory": f"{catalog}.{silver_schema}.inventory_silver",
        "orders_quarantine": f"{catalog}.{silver_schema}.orders_quarantine",
        "clickstream_quarantine": f"{catalog}.{silver_schema}.clickstream_quarantine",
        "inventory_quarantine": f"{catalog}.{silver_schema}.inventory_quarantine",
        "sku_performance": f"{catalog}.{gold_schema}.sku_performance_gold",
        "customer_360": f"{catalog}.{gold_schema}.customer_360_gold",
        "warehouse_risk": f"{catalog}.{gold_schema}.warehouse_risk_gold",
        "dq_quarantine_summary": f"{catalog}.{gold_schema}.dq_quarantine_summary_gold",
    }

def classify_stock_health(stock_qty: int, delayed_shipments: int) -> str:
    if stock_qty <= 10:
        return "CRITICAL"
    if stock_qty <= 30 or delayed_shipments >= 5:
        return "LOW"
    return "HEALTHY"

def compute_conversion_rate(orders: int, views: int) -> float:
    if views <= 0:
        return 0.0
    return round(orders / views, 4)

def classify_customer_tier(total_spend: float, total_orders: int) -> str:
    if total_spend >= 200.0 or total_orders >= 3:
        return "VIP"
    if total_orders >= 1:
        return "BUYER"
    return "BROWSER"

def classify_warehouse_risk(total_stock: int, delayed_shipments: int) -> str:
    if total_stock <= 15 or delayed_shipments >= 6:
        return "HIGH"
    if total_stock <= 40 or delayed_shipments >= 3:
        return "MEDIUM"
    return "LOW"

def build_sku_performance_gold(
    spark, catalog: str, silver_schema: str, gold_schema: str
) -> None:
    from pyspark.sql import functions as F  # type:ignore

    tables = get_gold_tables(catalog, silver_schema, gold_schema)
    base_skus = spark.createDataFrame([(s,) for s in SKUS], ["sku"])

    orders_agg = (
        spark.read.table(tables["orders"])
        .groupBy("sku")
        .agg(
            F.count("*").alias("total_orders"),
            F.sum(F.when(F.col("status") != "CREATED", 1).otherwise(0)).alias("paid_orders"),
            F.round(F.sum("amount"), 2).alias("gross_revenue"),
        )
    )

    clicks_agg = (
        spark.read.table(tables["clickstream"])
        .groupBy("sku")
        .agg(
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_carts"),
            F.sum(F.when(F.col("event_type") == "checkout_start", 1).otherwise(0)).alias("checkout_starts"),
        )
    )

    inv_agg = (
        spark.read.table(tables["inventory"])
        .groupBy("sku")
        .agg(
            F.sum("stock_qty").alias("total_stock_qty"),
            F.sum("delayed_shipments").alias("total_delayed_shipments"),
        )
    )

    gold_df = (
        base_skus
        .join(orders_agg, on="sku", how="left")
        .join(clicks_agg, on="sku", how="left")
        .join(inv_agg, on="sku", how="left")
        .fillna(0)
        .withColumn(
            "view_to_order_rate",
            F.when(F.col("page_views") > 0, F.round(F.col("total_orders") / F.col("page_views"), 4))
            .otherwise(F.lit(0.0)),
        )
        .withColumn(
            "stock_health",
            F.when(F.col("total_stock_qty") <= 10, F.lit("CRITICAL"))
            .when((F.col("total_stock_qty") <= 30) | (F.col("total_delayed_shipments") >= 5), F.lit("LOW"))
            .otherwise(F.lit("HEALTHY")),
        )
        .withColumn("_updated_at", F.current_timestamp())
    )

    (
        gold_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["sku_performance"])
    )

def build_customer_360_gold(
    spark, catalog: str, silver_schema: str, gold_schema: str
) -> None:
    from pyspark.sql import functions as F # type:ignore

    tables = get_gold_tables(catalog, silver_schema, gold_schema)

    orders_agg = (
        spark.read.table(tables["orders"])
        .groupBy(F.col("customer_email").alias("email"))
        .agg(
            F.count("*").alias("total_orders"),
            F.sum(F.when(F.col("status") != "CREATED", 1).otherwise(0)).alias("paid_orders"),
            F.round(F.sum("amount"), 2).alias("total_spend"),
        )
    )

    clicks_agg = (
        spark.read.table(tables["clickstream"])
        .groupBy(F.col("user_email").alias("email"))
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_carts"),
        )
    )

    gold_df = (
        orders_agg.join(clicks_agg, on="email", how="full_outer")
        .fillna(0)
        .withColumn(
            "customer_tier",
            F.when((F.col("total_spend") >= 200.0) | (F.col("total_orders") >= 3), F.lit("VIP"))
            .when(F.col("total_orders") >= 1, F.lit("BUYER"))
            .otherwise(F.lit("BROWSER")),
        )
        .withColumn("_updated_at", F.current_timestamp())
    )

    (
        gold_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["customer_360"])
    )

def build_warehouse_risk_gold(
    spark, catalog: str, silver_schema: str, gold_schema: str
) -> None:
    from pyspark.sql import functions as F # type:ignore

    tables = get_gold_tables(catalog, silver_schema, gold_schema)

    gold_df = (
        spark.read.table(tables["inventory"])
        .groupBy("warehouse")
        .agg(
            F.countDistinct("sku").alias("active_skus"),
            F.sum("stock_qty").alias("total_stock_qty"),
            F.sum("delayed_shipments").alias("total_delayed_shipments"),
        )
        .withColumn(
            "risk_level",
            F.when((F.col("total_stock_qty") <= 15) | (F.col("total_delayed_shipments") >= 6), F.lit("HIGH"))
            .when((F.col("total_stock_qty") <= 40) | (F.col("total_delayed_shipments") >= 3), F.lit("MEDIUM"))
            .otherwise(F.lit("LOW")),
        )
        .withColumn("_updated_at", F.current_timestamp())
    )

    (
        gold_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["warehouse_risk"])
    )

def build_dq_quarantine_summary_gold(
    spark, catalog: str, silver_schema: str, gold_schema: str
) -> None:
    from pyspark.sql import functions as F # type:ignore

    tables = get_gold_tables(catalog, silver_schema, gold_schema)

    q_orders = spark.read.table(tables["orders_quarantine"]).select(
        F.lit("orders_raw").alias("source_table"), F.col("_quarantine_reason")
    )
    q_clicks = spark.read.table(tables["clickstream_quarantine"]).select(
        F.lit("clickstream_raw").alias("source_table"), F.col("_quarantine_reason")
    )
    q_inv = spark.read.table(tables["inventory_quarantine"]).select(
        F.lit("inventory_raw").alias("source_table"), F.col("_quarantine_reason")
    )

    gold_df = (
        q_orders.unionByName(q_clicks)
        .unionByName(q_inv)
        .groupBy("source_table", "_quarantine_reason")
        .agg(F.count("*").alias("rejected_rows"))
        .withColumn("_updated_at", F.current_timestamp())
    )

    (
        gold_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tables["dq_quarantine_summary"])
    )