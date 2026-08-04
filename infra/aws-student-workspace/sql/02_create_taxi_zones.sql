CREATE EXTERNAL TABLE IF NOT EXISTS taxi_zones (
  locationid string,
  borough string,
  zone string,
  service_zone string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
  'separatorChar' = ',',
  'quoteChar' = '"',
  'escapeChar' = '\\'
)
STORED AS TEXTFILE
LOCATION 's3://ds-rebecca67520260731-workspace/data/taxi_zones/'
TBLPROPERTIES ('skip.header.line.count'='1');
