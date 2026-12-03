import sys
from pyspark.sql import SparkSession  # type:ignore
from ravenry.gold import build_daily_revenue_trend_gold

if __name__ == "__main__":
    catalog, silver_schema, gold_schema = sys.argv[1], sys.argv[2], sys.argv[3]
    spark = SparkSession.builder.getOrCreate()
    build_daily_revenue_trend_gold(spark, catalog, silver_schema, gold_schema)