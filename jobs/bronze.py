import os

from pyspark.sql import functions as F

from common import BRONZE, get_spark

SOURCE_GLOB = os.getenv("SOURCE_GLOB", "file:///opt/airflow/data/landing/*.csv")

spark = get_spark("couche bronze")

raw = spark.read.option("header", True).option("inferSchema", False).csv(SOURCE_GLOB)

bronze = (
    raw.withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
    .withColumn("trip_month", F.substring("trip_start_timestamp", 1, 7))
)

bronze.write.mode("overwrite").partitionBy("trip_month").parquet(BRONZE)
spark.stop()
