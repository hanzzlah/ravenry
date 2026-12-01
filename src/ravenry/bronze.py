from pyspark.sql import functions as F # type:ignore
BRONZE_AUDIT_COLS = ("_ingested_at", "_source_file")

def get_inventory_paths(catalog: str, bronze_schema: str) -> dict[str, str]:
    base_volume = f"/Volumes/{catalog}/{bronze_schema}/raw_landing"
    return {
        "source": f"{base_volume}/inventory",
        "checkpoint": f"{base_volume}/_checkpoints/inventory",
        "target_table": f"{catalog}.{bronze_schema}.inventory_raw",
    }

def ingest_inventory_bronze(spark, catalog: str, bronze_schema: str) -> None:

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