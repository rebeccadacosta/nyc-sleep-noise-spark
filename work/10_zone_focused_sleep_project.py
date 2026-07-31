from pyspark.sql import functions as F
from spark_helper import get_spark

spark = get_spark("ZoneFocusedSleepNoiseProject")

print("\n=== Zone-Focused Nighttime Noise and Taxi Activity Project ===\n")

# ------------------------------------------------------------
# 1. File paths
# ------------------------------------------------------------

NOISE_PATH = "/home/jovyan/work/data/311_noise_jan2024.csv"
TAXI_PATH = "/home/jovyan/work/data/yellow_tripdata_2024-01.parquet"
ZONES_PATH = "/home/jovyan/work/data/taxi_zone_lookup.csv"

OUTPUT_BASE = "/home/jovyan/work/data/zone_focused_output"

# ------------------------------------------------------------
# 2. Read data
# ------------------------------------------------------------

print("Reading 311 noise complaints...")
noise_raw = spark.read.option("header", True).csv(NOISE_PATH)

print("Reading yellow taxi trips...")
taxi_raw = spark.read.parquet(TAXI_PATH)

print("Reading taxi zone lookup...")
zones_raw = spark.read.option("header", True).csv(ZONES_PATH)

print("\n--- Raw dataset sizes ---")
print("311 noise complaint rows:", noise_raw.count())
print("Yellow taxi trip rows:", taxi_raw.count())
print("Taxi zone lookup rows:", zones_raw.count())

# ------------------------------------------------------------
# 3. Clean 311 nighttime noise complaint data
# ------------------------------------------------------------

noise_clean = (
    noise_raw
    .withColumn("created_ts", F.to_timestamp(F.col("created_date")))
    .withColumn("complaint_date", F.to_date(F.col("created_ts")))
    .withColumn("hour", F.hour(F.col("created_ts")))
    .withColumn("borough", F.upper(F.trim(F.col("borough"))))
    .withColumn("complaint_type", F.trim(F.col("complaint_type")))
    .withColumn("descriptor", F.trim(F.col("descriptor")))
    .fillna({
        "borough": "UNKNOWN",
        "complaint_type": "UNKNOWN",
        "descriptor": "UNKNOWN"
    })
    .filter(F.col("complaint_date").isNotNull())
    .filter((F.col("hour") >= 22) | (F.col("hour") < 6))
    .withColumn(
        "sleep_window",
        F.when(F.col("hour").isin(22, 23), "late_evening")
         .when(F.col("hour").isin(0, 1, 2), "after_midnight")
         .otherwise("early_morning")
    )
)

print("\nClean nighttime 311 noise rows:", noise_clean.count())

noise_hourly_borough = (
    noise_clean
    .groupBy("complaint_date", "hour", "borough")
    .agg(F.count("*").alias("noise_complaint_count"))
)

# ------------------------------------------------------------
# 4. Clean taxi data
# ------------------------------------------------------------

taxi_clean = (
    taxi_raw
    .withColumn("pickup_date", F.to_date(F.col("tpep_pickup_datetime")))
    .withColumn("hour", F.hour(F.col("tpep_pickup_datetime")))
    .withColumn("fare_amount", F.col("fare_amount").cast("double"))
    .withColumn("trip_distance", F.col("trip_distance").cast("double"))
    .withColumn("passenger_count", F.coalesce(F.col("passenger_count"), F.lit(1)))
    .withColumn("tip_amount", F.coalesce(F.col("tip_amount"), F.lit(0.0)))
    .filter(F.col("pickup_date").isNotNull())
    .filter((F.col("hour") >= 22) | (F.col("hour") < 6))
    .filter(F.col("fare_amount") > 0)
    .filter(F.col("trip_distance") > 0)
    .filter(F.col("trip_distance") < 100)
    .withColumn(
        "distance_bin",
        F.when(F.col("trip_distance") < 2, "short")
         .when(F.col("trip_distance") < 10, "medium")
         .when(F.col("trip_distance") < 50, "long")
         .otherwise("very_long")
    )
    .withColumn(
        "sleep_window",
        F.when(F.col("hour").isin(22, 23), "late_evening")
         .when(F.col("hour").isin(0, 1, 2), "after_midnight")
         .otherwise("early_morning")
    )
)

print("Clean nighttime taxi rows:", taxi_clean.count())

# ------------------------------------------------------------
# 5. Clean taxi zone lookup
# ------------------------------------------------------------

zones_clean = (
    zones_raw
    .select(
        F.col("LocationID").cast("int").alias("zone_id"),
        F.upper(F.trim(F.col("Borough"))).alias("zone_borough"),
        F.trim(F.col("Zone")).alias("zone_name"),
        F.trim(F.col("service_zone")).alias("service_zone")
    )
)

# ------------------------------------------------------------
# 6. Join taxi trips with taxi zones
# ------------------------------------------------------------
# This is the main narrowing step based on the professor's feedback.
# Taxi pickup location IDs are joined to taxi zone names.

taxi_with_zones = (
    taxi_clean
    .join(
        F.broadcast(zones_clean),
        taxi_clean["PULocationID"] == zones_clean["zone_id"],
        "left"
    )
    .withColumn("zone_borough", F.coalesce(F.col("zone_borough"), F.lit("UNKNOWN")))
    .withColumn("zone_name", F.coalesce(F.col("zone_name"), F.lit("UNKNOWN")))
)

# ------------------------------------------------------------
# 7. Find top nighttime taxi zones
# ------------------------------------------------------------

top_nighttime_taxi_zones = (
    taxi_with_zones
    .groupBy("zone_borough", "zone_name")
    .agg(
        F.count("*").alias("nighttime_taxi_trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("trip_distance").alias("avg_trip_distance")
    )
    .filter(F.col("zone_name") != "UNKNOWN")
    .orderBy(F.col("nighttime_taxi_trips").desc())
)

print("\n--- Result 1: Top nighttime taxi zones ---")
top_nighttime_taxi_zones.show(20, truncate=False)

# ------------------------------------------------------------
# 8. Narrow to focused taxi zones
# ------------------------------------------------------------
# To keep the study focused, I am using high-activity Manhattan taxi zones
# instead of analyzing every zone in the entire city.

focus_zones = [
    "Midtown Center",
    "Times Sq/Theatre District",
    "Penn Station/Madison Sq West",
    "Upper East Side South",
    "Upper East Side North"
]

focused_taxi = (
    taxi_with_zones
    .filter(F.col("zone_borough") == "MANHATTAN")
    .filter(F.col("zone_name").isin(focus_zones))
)

focused_taxi_hourly = (
    focused_taxi
    .groupBy("pickup_date", "hour", "sleep_window", "zone_borough", "zone_name")
    .agg(
        F.count("*").alias("taxi_trip_count"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("trip_distance").alias("avg_trip_distance"),
        F.avg("passenger_count").alias("avg_passenger_count")
    )
)

focused_zone_summary = (
    focused_taxi
    .groupBy("zone_borough", "zone_name")
    .agg(
        F.count("*").alias("total_nighttime_taxi_trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("trip_distance").alias("avg_trip_distance")
    )
    .orderBy(F.col("total_nighttime_taxi_trips").desc())
)

print("\n--- Result 2: Focused taxi zones summary ---")
focused_zone_summary.show(truncate=False)

# ------------------------------------------------------------
# 9. Add borough-level nighttime noise context
# ------------------------------------------------------------
# The 311 sample has borough and coordinates, but the current taxi zone lookup
# file only gives zone IDs for taxi data. Since we are not doing a polygon
# spatial join here, 311 noise is used as borough-level sleep/noise context.

focused_zone_noise_context = (
    focused_taxi_hourly.alias("t")
    .join(
        noise_hourly_borough.alias("n"),
        (F.col("t.pickup_date") == F.col("n.complaint_date")) &
        (F.col("t.hour") == F.col("n.hour")) &
        (F.col("t.zone_borough") == F.col("n.borough")),
        "left"
    )
    .select(
        F.col("t.pickup_date").alias("activity_date"),
        F.col("t.hour"),
        F.col("t.sleep_window"),
        F.col("t.zone_borough"),
        F.col("t.zone_name"),
        F.col("t.taxi_trip_count"),
        F.coalesce(F.col("n.noise_complaint_count"), F.lit(0)).alias("borough_noise_complaints"),
        F.col("t.avg_fare"),
        F.col("t.avg_trip_distance"),
        F.col("t.avg_passenger_count")
    )
)

focused_zone_noise_summary = (
    focused_zone_noise_context
    .groupBy("zone_name", "sleep_window")
    .agg(
        F.sum("taxi_trip_count").alias("total_taxi_trips"),
        F.sum("borough_noise_complaints").alias("total_borough_noise_context"),
        F.avg("avg_fare").alias("avg_fare"),
        F.avg("avg_trip_distance").alias("avg_trip_distance")
    )
    .orderBy(F.col("total_taxi_trips").desc())
)

print("\n--- Result 3: Focused zones with borough-level noise context ---")
focused_zone_noise_summary.show(30, truncate=False)

# ------------------------------------------------------------
# 10. Top noise descriptors
# ------------------------------------------------------------

top_noise_descriptors = (
    noise_clean
    .groupBy("borough", "descriptor")
    .agg(F.count("*").alias("complaint_count"))
    .orderBy(F.col("complaint_count").desc())
)

print("\n--- Result 4: Top noise descriptors ---")
top_noise_descriptors.show(20, truncate=False)

# ------------------------------------------------------------
# 11. Sleep window summary
# ------------------------------------------------------------

sleep_window_summary = (
    noise_clean
    .groupBy("sleep_window", "borough")
    .agg(F.count("*").alias("noise_complaint_count"))
    .orderBy("sleep_window", F.col("noise_complaint_count").desc())
)

print("\n--- Result 5: Sleep window noise summary ---")
sleep_window_summary.show(30, truncate=False)

# ------------------------------------------------------------
# 12. Save outputs
# ------------------------------------------------------------

def save_csv(df, folder_name):
    output_path = f"{OUTPUT_BASE}/{folder_name}"
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)
    print(f"Saved: {output_path}")


save_csv(top_nighttime_taxi_zones, "top_nighttime_taxi_zones")
save_csv(focused_zone_summary, "focused_zone_summary")
save_csv(focused_zone_noise_summary, "focused_zone_noise_summary")
save_csv(top_noise_descriptors, "top_noise_descriptors")
save_csv(sleep_window_summary, "sleep_window_summary")

print("\nFinal zone-focused project run complete.")
print("Outputs saved in: work/data/zone_focused_output")

spark.stop()