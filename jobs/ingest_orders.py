import sys
from pyspark.dbutils import DBUtils # type: ignore
from pyspark.sql import SparkSession # type: ignore
from ravenry.bronze import ingest_orders_bronze

if __name__ == "__main__":
    catalog, bronze_schema = sys.argv[1], sys.argv[2]
    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)
    db_uri = dbutils.secrets.get(scope="ravenry", key="supabase_db_url")
    ingest_orders_bronze(spark, catalog, bronze_schema, db_uri)