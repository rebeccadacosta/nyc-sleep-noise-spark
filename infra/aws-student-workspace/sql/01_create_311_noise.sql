CREATE EXTERNAL TABLE IF NOT EXISTS noise_311_jan2024 (
  created_date string,
  closed_date string,
  complaint_type string,
  descriptor string,
  borough string,
  incident_zip string,
  latitude string,
  longitude string,
  agency string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
  'separatorChar' = ',',
  'quoteChar' = '"',
  'escapeChar' = '\\'
)
STORED AS TEXTFILE
LOCATION 's3://ds-rebecca67520260731-workspace/data/311_noise/'
TBLPROPERTIES ('skip.header.line.count'='1');
