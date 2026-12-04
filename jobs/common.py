import os

from pyspark.sql import SparkSession

LAKE_ROOT = os.getenv("LAKE_ROOT", "/opt/airflow/data/lake")
BRONZE = f"{LAKE_ROOT}/bronze/taxi_trips"
SILVER = f"{LAKE_ROOT}/silver/taxi_trips"
SILVER_REJECTED = f"{LAKE_ROOT}/silver/taxi_trips_rejected"
GOLD = f"{LAKE_ROOT}/gold"


def get_spark(app_name):
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
