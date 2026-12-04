from pyspark.sql import Window
from pyspark.sql import functions as F

from common import GOLD, SILVER, get_spark

spark = get_spark("couche gold")
silver = spark.read.parquet(SILVER)

# KPIs par jour : revenus, nombre de trajets, durée moyenne
daily_kpis = silver.groupBy("trip_date").agg(
    F.count("*").alias("nb_trips"),
    F.round(F.sum("trip_total"), 2).alias("revenue"),
    F.round(F.avg("trip_total"), 2).alias("avg_trip_total"),
    F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
    F.round(F.avg("trip_miles"), 2).alias("avg_distance_miles"),
).orderBy("trip_date")

# Top 10 des zones de prise en charge
zones_pickup= (
    silver.filter(F.col("pickup_community_area").isNotNull())
    .groupBy("pickup_community_area")
    .agg(
        F.count("*").alias("nb_trips"),
        F.round(F.sum("trip_total"), 2).alias("revenue"),
    )
    .withColumn("rank", F.row_number().over(Window.orderBy(F.col("nb_trips").desc())))
    .filter("rank <= 10")
)

#  Top 10 des compagnies par revenu
company_stats = (
    silver.filter(F.col("company").isNotNull())
    .groupBy("company")
    .agg(
        F.count("*").alias("nb_trips"),
        F.round(F.sum("trip_total"), 2).alias("revenue"),
        F.round(F.avg("trip_total"), 2).alias("avg_trip_total"),
    )
    .withColumn("rank", F.row_number().over(Window.orderBy(F.col("revenue").desc())))
    .filter("rank <= 10")
)

# Top 10 des trajets zone de départ -> zone d'arrivée
top_routes = (
    silver.filter(F.col("pickup_community_area").isNotNull() & F.col("dropoff_community_area").isNotNull())
    .groupBy("pickup_community_area", "dropoff_community_area")
    .agg(
        F.count("*").alias("nb_trips"),
        F.round(F.avg("trip_total"), 2).alias("avg_trip_total"),
        F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
    )
    .withColumn("rank", F.row_number().over(Window.orderBy(F.col("nb_trips").desc())))
    .filter("rank <= 10")
)

tables = {
    "daily_kpis": daily_kpis,
    "top_pickup_zones": zones_pickup,
    "company_stats": company_stats,
    "top_routes": top_routes,
}

for name, df in tables.items():
    df.write.mode("overwrite").parquet(f"{GOLD}/{name}")


spark.stop()
