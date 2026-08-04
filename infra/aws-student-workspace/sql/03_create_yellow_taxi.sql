CREATE EXTERNAL TABLE IF NOT EXISTS yellow_taxi_jan2024 (
  vendorid bigint,
  tpep_pickup_datetime timestamp,
  tpep_dropoff_datetime timestamp,
  passenger_count double,
  trip_distance double,
  ratecodeid double,
  store_and_fwd_flag string,
  pulocationid bigint,
  dolocationid bigint,
  payment_type bigint,
  fare_amount double,
  extra double,
  mta_tax double,
  tip_amount double,
  tolls_amount double,
  improvement_surcharge double,
  total_amount double,
  congestion_surcharge double,
  airport_fee double
)
STORED AS PARQUET
LOCATION 's3://ds-rebecca67520260731-workspace/data/yellow/';
