#!/usr/bin/env bash
set -euo pipefail

mkdir -p work/data

echo "Downloading NYC TLC Yellow Taxi January 2024 Parquet..."
curl -L "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet" \
  -o work/data/yellow_tripdata_2024-01.parquet

echo "Downloading NYC TLC Taxi Zone Lookup CSV..."
curl -L "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv" \
  -o work/data/taxi_zone_lookup.csv

echo "Downloading NYC 311 January 2024 noise complaint sample..."
curl -G "https://data.cityofnewyork.us/resource/erm2-nwe9.csv" \
  --data-urlencode "\$limit=50000" \
  --data-urlencode "\$select=created_date,closed_date,complaint_type,descriptor,borough,incident_zip,latitude,longitude,agency" \
  --data-urlencode "\$where=created_date between '2024-01-01T00:00:00' and '2024-02-01T00:00:00' AND complaint_type like '%Noise%'" \
  -o work/data/311_noise_jan2024.csv

echo "Done. Files saved in work/data/"
ls -lh work/data/
