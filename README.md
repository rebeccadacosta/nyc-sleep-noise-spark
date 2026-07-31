# Nighttime Noise and Sleep Environment in NYC

## Project Overview

This project uses Apache Spark to analyze nighttime noise complaints in New York City as a proxy for possible sleep disruption. The idea is that areas with more nighttime noise complaints may represent a worse sleep environment, especially during late evening and early morning hours.

The project combines NYC 311 noise complaint data with NYC yellow taxi trip data and NYC taxi zone lookup data. The taxi data is used as a second large dataset to compare nighttime noise patterns with late-night city activity.

## Updated Final Focus

Based on professor feedback, I narrowed the project to focus more directly on the NYC taxi zone dataset. The original version looked at broad borough-level nighttime noise patterns. The final version uses taxi zones to identify specific high-activity areas, then compares those areas with nighttime 311 noise complaint context.

This makes the project more focused because the taxi zone lookup table allows taxi pickup activity to be studied by specific zone names instead of only by borough.

## Research Question

Which NYC boroughs and nighttime hours show higher levels of possible sleep-disrupting noise, and how does this compare with late-night taxi activity?

## Datasets Used

### 1. NYC 311 Noise Complaints

This dataset contains public 311 service request records. For this project, I filtered the data to noise-related complaints from January 2024.

Important columns used:

- created_date
- closed_date
- complaint_type
- descriptor
- borough
- incident_zip
- latitude
- longitude
- agency

### 2. NYC Yellow Taxi Trips

This dataset contains yellow taxi trip records for January 2024.

Important columns used:

- tpep_pickup_datetime
- tpep_dropoff_datetime
- passenger_count
- trip_distance
- fare_amount
- tip_amount
- payment_type
- PULocationID

### 3. NYC Taxi Zone Lookup

This lookup table connects taxi location IDs to borough and zone names.

Important columns used:

- LocationID
- Borough
- Zone
- service_zone

## Local Data Size

The local Spark run processed:

- 38,678 NYC 311 noise complaint records
- 2,964,624 NYC yellow taxi trip records
- 265 taxi zone lookup records

## Tools Used

- Apache Spark
- PySpark
- Docker
- VS Code
- NYC Open Data
- NYC TLC Taxi Trip Records

## Local Project Files

Main project script:

- work/09_sleep_noise_project.py

Input data:

- work/data/311_noise_jan2024.csv
- work/data/yellow_tripdata_2024-01.parquet
- work/data/taxi_zone_lookup.csv

Output folder:

- work/data/sleep_project_output/

## How to Run Locally

From the code-starter folder, start Docker and Spark:

- make up

Confirm the containers are running:

- docker compose ps

Run the project:

- docker compose exec pyspark python /home/jovyan/work/09_sleep_noise_project.py

Check the output folder:

- ls -lh work/data/sleep_project_output

## Preprocessing Steps

The Spark pipeline performs several preprocessing steps before analysis.

### 311 Noise Complaint Data

The 311 data was cleaned by:

- Converting the created date into timestamp, date, and hour columns
- Standardizing borough names using uppercase formatting
- Filling missing borough values
- Filtering the data to nighttime hours from 10 PM to 6 AM
- Grouping complaints by date, hour, and borough

### Taxi Trip Data

The taxi data was cleaned by:

- Removing trips with zero or negative fare amounts
- Removing trips with zero or unrealistic trip distances
- Filling missing passenger counts
- Filling missing tip amounts
- Creating pickup date and pickup hour columns
- Filtering the data to nighttime hours from 10 PM to 6 AM
- Creating trip distance bins such as short, medium, and long trips

## Cross-Source Joins

The project uses two important joins.

### Join 1: Taxi Trips and Taxi Zones

Taxi trips are joined with the taxi zone lookup table using pickup location ID. This adds borough information to each taxi trip.

### Join 2: Noise Complaints and Taxi Activity

Hourly noise complaints are joined with hourly taxi activity using date, hour, and borough.

This makes it possible to compare nighttime noise complaint levels with late-night taxi activity.

## Performance Tuning

The project uses a broadcast join for the taxi zone lookup table. This is useful because the zone table is very small compared with the taxi trip dataset. Broadcasting the small table helps Spark avoid a larger shuffle during the join.

The project also saves output tables so the results can be reused without rerunning the full pipeline every time.

## Main Results

### Result 1: Nighttime Noise by Borough

Manhattan had the highest number of nighttime noise complaints with 4,979 complaints. Brooklyn was very close with 4,947 complaints. Queens had 3,486 complaints, Bronx had 3,440, and Staten Island had 340.

### Result 2: Nighttime Noise by Hour

The noisiest hours were 10 PM, 11 PM, and midnight.

- 10 PM: 3,481 complaints
- 11 PM: 3,451 complaints
- 12 AM: 3,173 complaints

This suggests that the strongest sleep-disruption period in this sample is from around 10 PM to midnight.

### Result 3: Noise Compared With Taxi Activity

Manhattan had high noise complaints and very high taxi activity. Brooklyn had almost the same number of noise complaints as Manhattan, but much lower taxi activity.

This suggests that nighttime noise is not only connected to taxi movement. Other possible factors include residential noise, loud music, parties, construction, neighborhood density, and general nightlife activity.

## Limitations

This project does not directly measure sleep quality. It uses nighttime 311 noise complaints as a proxy for possible sleep disruption.

The local version only uses January 2024 data. The cloud version will scale the same idea to a larger dataset.

