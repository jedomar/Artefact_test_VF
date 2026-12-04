from pyspark.sql import functions as F

from common import BRONZE, SILVER, SILVER_REJECTED, get_spark

MAX_REJECT_RATIO = 0.20

spark = get_spark("couche silver")
bronze = spark.read.parquet(BRONZE)

# Typage
typed = bronze.select(
    F.trim("trip_id").alias("trip_id"),
    "taxi_id",
    F.to_timestamp("trip_start_timestamp").alias("trip_start_ts"),
    F.to_timestamp("trip_end_timestamp").alias("trip_end_ts"),
    F.col("trip_seconds").cast("int").alias("trip_seconds"),
    F.col("trip_miles").cast("double").alias("trip_miles"),
    F.col("pickup_community_area").cast("int").alias("pickup_community_area"),
    F.col("dropoff_community_area").cast("int").alias("dropoff_community_area"),
    F.col("fare").cast("double").alias("fare"),
    F.col("tips").cast("double").alias("tips"),
    F.col("trip_total").cast("double").alias("trip_total"),
    "payment_type",
    "company",
)

# Dédoublonnage sur la clé
deduped = typed.dropDuplicates(["trip_id"])

# qualité, la raison de rejet par ligne invalide
reject_reason = (
    F.when(F.col("trip_id").isNull() | (F.col("trip_id") == ""), "trip_id_null")
    .when(F.col("trip_start_ts").isNull() | F.col("trip_end_ts").isNull(), "timestamp_null")
    .when(F.col("trip_end_ts") < F.col("trip_start_ts"), "end_before_start")
    .when(F.col("trip_seconds").isNull() | (F.col("trip_seconds") <= 0) | (F.col("trip_seconds") > 86400), "bad_duration")
    .when(F.col("trip_miles").isNull() | (F.col("trip_miles") < 0), "bad_distance")
    .when(F.col("trip_total").isNull() | (F.col("trip_total") < 0), "bad_amount")
)
checked = deduped.withColumn("reject_reason", reject_reason).cache()

valid = checked.filter(F.col("reject_reason").isNull()).drop("reject_reason")
rejected = checked.filter(F.col("reject_reason").isNotNull())

# Colonnes dérivées
silver = valid.withColumn("trip_date", F.to_date("trip_start_ts"))
    

silver.write.mode("overwrite").partitionBy("trip_date").parquet(SILVER)
rejected.write.mode("overwrite").parquet(SILVER_REJECTED)

# Contrôle global
n_dedup, n_ok, n_ko = deduped.count(), valid.count(), rejected.count()
print(f"[silver] apres_dedup={n_dedup} valides={n_ok} rejetes={n_ko}")
rejected.groupBy("reject_reason").count().show()


spark.stop()
