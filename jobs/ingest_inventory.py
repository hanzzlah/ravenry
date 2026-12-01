import sys
from pyspark.sql import SparkSession # type:ignore
from ravenry.bronze import ingest_inventory_bronze

if __name__ == "__main__":
    catalog, bronze_schema = sys.argv[1], sys.argv[2]
    spark = SparkSession.builder.getOrCreate()
    ingest_inventory_bronze(spark, catalog, bronze_schema)