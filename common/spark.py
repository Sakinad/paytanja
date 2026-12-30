import os
from pyspark.sql import SparkSession
from config import WAREHOUSE

def session(nom):
    return (SparkSession.builder.appName(nom)
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0,"
                "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", WAREHOUSE)
        .config("spark.sql.defaultCatalog", "lake")
        .config("spark.driver.memory", os.environ.get("PAYTANJA_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate())
