WITH noise_clean AS (
  SELECT
    substr(created_date, 1, 10) AS noise_date,
    cast(substr(created_date, 12, 2) AS integer) AS noise_hour,
    upper(trim(borough)) AS borough,
    descriptor,
    CASE
      WHEN cast(substr(created_date, 12, 2) AS integer) IN (22, 23) THEN 'late_evening'
      WHEN cast(substr(created_date, 12, 2) AS integer) IN (0, 1, 2) THEN 'after_midnight'
      ELSE 'early_morning'
    END AS sleep_window
  FROM noise_311_jan2024
  WHERE created_date IS NOT NULL
    AND complaint_type LIKE '%Noise%'
    AND (
      cast(substr(created_date, 12, 2) AS integer) >= 22
      OR cast(substr(created_date, 12, 2) AS integer) < 6
    )
),

noise_hourly_borough AS (
  SELECT
    noise_date,
    noise_hour,
    borough,
    sleep_window,
    count(*) AS borough_noise_complaints
  FROM noise_clean
  GROUP BY noise_date, noise_hour, borough, sleep_window
),

taxi_clean AS (
  SELECT
    cast(date(tpep_pickup_datetime) AS varchar) AS pickup_date,
    hour(tpep_pickup_datetime) AS pickup_hour,
    pulocationid,
    fare_amount,
    trip_distance,
    CASE
      WHEN hour(tpep_pickup_datetime) IN (22, 23) THEN 'late_evening'
      WHEN hour(tpep_pickup_datetime) IN (0, 1, 2) THEN 'after_midnight'
      ELSE 'early_morning'
    END AS sleep_window
  FROM yellow_taxi_jan2024
  WHERE tpep_pickup_datetime IS NOT NULL
    AND date(tpep_pickup_datetime) >= date '2024-01-01'
    AND date(tpep_pickup_datetime) < date '2024-02-01'
    AND (
      hour(tpep_pickup_datetime) >= 22
      OR hour(tpep_pickup_datetime) < 6
    )
    AND fare_amount > 0
    AND trip_distance > 0
    AND trip_distance < 100
),

taxi_with_zones AS (
  SELECT
    z.borough AS zone_borough,
    z.zone AS zone_name,
    t.pickup_date,
    t.pickup_hour,
    t.sleep_window,
    t.fare_amount,
    t.trip_distance
  FROM taxi_clean t
  JOIN taxi_zones z
    ON t.pulocationid = cast(z.locationid AS bigint)
),

focused_taxi_hourly AS (
  SELECT
    zone_borough,
    zone_name,
    pickup_date,
    pickup_hour,
    sleep_window,
    count(*) AS taxi_trip_count,
    avg(fare_amount) AS avg_fare,
    avg(trip_distance) AS avg_trip_distance
  FROM taxi_with_zones
  WHERE zone_borough = 'Manhattan'
    AND zone_name IN (
      'Times Sq/Theatre District',
      'Penn Station/Madison Sq West',
      'Midtown Center',
      'Upper East Side South',
      'Upper East Side North'
    )
  GROUP BY zone_borough, zone_name, pickup_date, pickup_hour, sleep_window
),

focused_zone_noise_context AS (
  SELECT
    f.zone_name,
    f.sleep_window,
    f.taxi_trip_count,
    n.borough_noise_complaints,
    f.avg_fare,
    f.avg_trip_distance
  FROM focused_taxi_hourly f
  LEFT JOIN noise_hourly_borough n
    ON f.pickup_date = n.noise_date
   AND f.pickup_hour = n.noise_hour
   AND upper(f.zone_borough) = n.borough
)

SELECT
  zone_name,
  sleep_window,
  sum(taxi_trip_count) AS total_taxi_trips,
  sum(coalesce(borough_noise_complaints, 0)) AS total_borough_noise_context,
  round(avg(avg_fare), 2) AS avg_fare,
  round(avg(avg_trip_distance), 2) AS avg_trip_distance
FROM focused_zone_noise_context
GROUP BY zone_name, sleep_window
ORDER BY total_taxi_trips DESC;
