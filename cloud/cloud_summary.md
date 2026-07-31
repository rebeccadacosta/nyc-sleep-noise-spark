# Cloud Results Summary

## Cloud Platform Used

The cloud portion of the project used AWS with S3, Athena, and Glue.

## Cloud Resources Created

Terraform created:

- S3 bucket: ds-rebecca67520260731-workspace
- Athena workgroup: ds-rebecca67520260731
- Glue database: ds_rebecca67520260731
- S3 public access block

EMR Serverless and the Spark notebook were left disabled to keep the cloud run lower-risk and cost controlled.

## Cloud Data Uploaded

The following project datasets were uploaded to S3:

- 311 noise complaints CSV
- Yellow taxi January 2024 Parquet file
- Taxi zone lookup CSV

The cloud table count check returned:

- taxi_zones: 265 rows
- yellow_taxi_jan2024: 2,964,624 rows
- noise_311_jan2024: 38,678 rows

## Cloud Query Performed

The final Athena query recreated the narrowed taxi-zone analysis in the cloud. It joined:

- yellow taxi trips
- taxi zone lookup table
- 311 nighttime noise complaint context

The query focused on selected high-activity Manhattan taxi zones:

- Times Sq/Theatre District
- Penn Station/Madison Sq West
- Midtown Center
- Upper East Side South
- Upper East Side North

## Cost Controls Used

The cloud version used only S3, Athena, and Glue. EMR Serverless and Spark notebook resources were not enabled. The Athena workgroup was configured with a 100 MB per-query scan cap.
