import sys
from pyspark.dbutils import DBUtils # type: ignore
from pyspark.sql import SparkSession # type: ignore
from ravenry.bronze import ingest_clickstream_bronze

if __name__ == "__main__":
    catalog, bronze_schema = sys.argv[1], sys.argv[2]
    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)

    bootstrap = dbutils.secrets.get(scope="ravenry", key="aiven_bootstrap_server")
    ca_pem = dbutils.secrets.get(scope="ravenry", key="aiven_ca_pem")
    cert_pem = dbutils.secrets.get(scope="ravenry", key="aiven_service_cert")
    key_pem = dbutils.secrets.get(scope="ravenry", key="aiven_service_key")

    ingest_clickstream_bronze(spark, catalog, bronze_schema, bootstrap, ca_pem, cert_pem, key_pem)