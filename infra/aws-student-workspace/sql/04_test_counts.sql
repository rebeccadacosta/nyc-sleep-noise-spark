SELECT 'noise_311_jan2024' AS table_name, count(*) AS row_count
FROM noise_311_jan2024

UNION ALL

SELECT 'taxi_zones' AS table_name, count(*) AS row_count
FROM taxi_zones

UNION ALL

SELECT 'yellow_taxi_jan2024' AS table_name, count(*) AS row_count
FROM yellow_taxi_jan2024;
