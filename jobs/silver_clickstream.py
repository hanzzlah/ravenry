import sys
from pyspark.sql import SparkSession # type:ignore
from ravenry.silver import process_clickstream_silver

if __name__ == "__main__":
    catalog, bronze_schema, silver_schema = sys.argv[1], sys.argv[2], sys.argv[3]
    spark = SparkSession.builder.getOrCreate()
    process_clickstream_silver(spark, catalog, bronze_schema, silver_schema)