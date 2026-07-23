from pyspark.sql import functions as F
from spark_helper import get_spark

spark = get_spark("SleepNoiseProject")

print("\n=== Nighttime Noise and Sleep Environment in NYC ===\n")

# Read the files I need for the project
print("Reading 311 noise complaints...")
noise = spark.read.option("header", True).csv("/home/jovyan/work/data/311_noise_jan2024.csv")

print("Reading taxi trips...")
trips = spark.read.parquet("/home/jovyan/work/data/yellow_tripdata_2024-01.parquet")

print("Reading taxi zone lookup...")
zones = spark.read.option("header", True).csv("/home/jovyan/work/data/taxi_zone_lookup.csv")

print("\n311 rows:", noise.count())
print("Taxi rows:", trips.count())
print("Zone rows:", zones.count())


# Clean the 311 noise complaint data
clean_noise = (
    noise
    .withColumn("created_ts", F.to_timestamp(F.col("created_date")))
    .withColumn("complaint_date", F.to_date(F.col("created_ts")))
    .withColumn("hour", F.hour(F.col("created_ts")))
    .withColumn("borough", F.upper(F.col("borough")))
    .fillna({"borough": "UNKNOWN"})
    .filter(F.col("complaint_date").isNotNull())
    .filter((F.col("hour") >= 22) | (F.col("hour") < 6))
)

noise_hourly = (
    clean_noise
    .groupBy("complaint_date", "hour", "borough")
    .agg(F.count("*").alias("noise_complaint_count"))
)

print("\n--- Sample of cleaned nighttime noise complaints ---")
clean_noise.select(
    "complaint_date",
    "hour",
    "borough",
    "complaint_type",
    "descriptor"
).show(10, truncate=False)


# Clean the taxi data and keep nighttime trips
clean_trips = (
    trips
    .filter(F.col("fare_amount") > 0)
    .filter(F.col("trip_distance") > 0)
    .filter(F.col("trip_distance") < 100)
    .fillna({
        "passenger_count": 1,
        "tip_amount": 0
    })
    .withColumn("pickup_date", F.to_date(F.col("tpep_pickup_datetime")))
    .withColumn("hour", F.hour(F.col("tpep_pickup_datetime")))
    .filter((F.col("hour") >= 22) | (F.col("hour") < 6))
    .withColumn(
        "distance_bin",
        F.when(F.col("trip_distance") < 2, "short")
         .when(F.col("trip_distance") < 10, "medium")
         .when(F.col("trip_distance") < 50, "long")
         .otherwise("very_long")
    )
    .withColumn("fare_per_mile", F.col("fare_amount") / F.col("trip_distance"))
)


# Add borough names to the taxi trips
trips_with_zones = clean_trips.join(
    F.broadcast(zones),
    clean_trips["PULocationID"] == zones["LocationID"].cast("int"),
    "left"
)

taxi_hourly = (
    trips_with_zones
    .withColumn("borough", F.upper(F.col("Borough")))
    .fillna({"borough": "UNKNOWN"})
    .groupBy("pickup_date", "hour", "borough")
    .agg(
        F.count("*").alias("taxi_trip_count"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("trip_distance").alias("avg_distance"),
        F.avg("fare_per_mile").alias("avg_fare_per_mile")
    )
)

print("\n--- Sample of nighttime taxi activity ---")
taxi_hourly.show(10, truncate=False)


# Join noise complaints and taxi activity by date, hour, and borough
joined = noise_hourly.join(
    taxi_hourly,
    (noise_hourly["complaint_date"] == taxi_hourly["pickup_date"]) &
    (noise_hourly["hour"] == taxi_hourly["hour"]) &
    (noise_hourly["borough"] == taxi_hourly["borough"]),
    "left"
)

joined_clean = joined.fillna({
    "taxi_trip_count": 0,
    "avg_fare": 0,
    "avg_distance": 0,
    "avg_fare_per_mile": 0
})


# Borough-level result
borough_summary = (
    joined_clean
    .groupBy(noise_hourly["borough"])
    .agg(
        F.sum("noise_complaint_count").alias("total_noise_complaints"),
        F.sum("taxi_trip_count").alias("total_taxi_trips")
    )
    .orderBy(F.col("total_noise_complaints").desc())
)


# Hour-level result
hour_summary = (
    joined_clean
    .groupBy(noise_hourly["hour"])
    .agg(
        F.sum("noise_complaint_count").alias("total_noise_complaints"),
        F.sum("taxi_trip_count").alias("total_taxi_trips")
    )
    .orderBy(F.col("hour"))
)


# Compare noise complaints with taxi activity
noise_vs_taxi = (
    joined_clean
    .groupBy(noise_hourly["borough"], noise_hourly["hour"])
    .agg(
        F.sum("noise_complaint_count").alias("total_noise_complaints"),
        F.sum("taxi_trip_count").alias("total_taxi_trips"),
        F.avg("avg_fare").alias("avg_fare")
    )
    .orderBy(F.col("total_noise_complaints").desc())
)

print("\n--- Result 1: Nighttime noise complaints by borough ---")
borough_summary.show(truncate=False)

print("\n--- Result 2: Nighttime noise complaints by hour ---")
hour_summary.show(truncate=False)

print("\n--- Result 3: Noise complaints compared with taxi activity ---")
noise_vs_taxi.show(20, truncate=False)


# Save the final result tables
borough_summary.write.mode("overwrite").csv(
    "/home/jovyan/work/data/sleep_project_output/borough_summary",
    header=True
)

hour_summary.write.mode("overwrite").csv(
    "/home/jovyan/work/data/sleep_project_output/hour_summary",
    header=True
)

noise_vs_taxi.write.mode("overwrite").csv(
    "/home/jovyan/work/data/sleep_project_output/noise_vs_taxi",
    header=True
)

print("\nProject run complete.")
print("Outputs saved in: work/data/sleep_project_output")

spark.stop()