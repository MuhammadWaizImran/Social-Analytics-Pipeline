-- Run these in Snowsight (Phase 8 of the guide)

-- Step 8.2: Database, Warehouse, Schemas
CREATE WAREHOUSE social_pipeline_wh
  WITH WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;

CREATE DATABASE social_analytics;

CREATE SCHEMA social_analytics.raw;
CREATE SCHEMA social_analytics.staging;
CREATE SCHEMA social_analytics.marts;

-- Step 8.3: Storage Integration (replace ARN with your IAM role)
CREATE STORAGE INTEGRATION s3_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::YOUR_ACCOUNT_ID:role/SnowflakeS3Role'
  STORAGE_ALLOWED_LOCATIONS = (
    's3://YOUR-NAME-social-analytics-pipeline/raw/',
    's3://YOUR-NAME-social-analytics-pipeline/processed/'
  );

-- Run this after creating the integration to get the IAM user ARN / external ID
-- needed to finish setting up the AWS IAM role trust policy:
DESC INTEGRATION s3_integration;

-- Stage + file format + raw tables
CREATE STAGE social_analytics.raw.s3_stage
  STORAGE_INTEGRATION = s3_integration
  URL = 's3://YOUR-NAME-social-analytics-pipeline/raw/';

CREATE FILE FORMAT social_analytics.raw.parquet_format TYPE = 'PARQUET';

CREATE TABLE social_analytics.raw.weather_raw (
    city STRING, avg_temperature FLOAT, avg_humidity FLOAT,
    record_count INT, window_start TIMESTAMP, window_end TIMESTAMP
);

CREATE TABLE social_analytics.raw.iot_raw (
    device_id STRING, avg_temperature FLOAT, avg_humidity FLOAT,
    avg_battery FLOAT, record_count INT, window_start TIMESTAMP, window_end TIMESTAMP
);

CREATE TABLE social_analytics.raw.traffic_raw (
    avg_current_speed FLOAT, avg_free_flow_speed FLOAT,
    record_count INT, window_start TIMESTAMP, window_end TIMESTAMP
);

CREATE TABLE social_analytics.raw.news_raw (
    source_name STRING, article_count INT, window_start TIMESTAMP, window_end TIMESTAMP
);

CREATE TABLE social_analytics.raw.stocks_raw (
    symbol STRING, avg_price FLOAT, record_count INT,
    window_start TIMESTAMP, window_end TIMESTAMP
);

-- Load each table from its S3 prefix
COPY INTO social_analytics.raw.weather_raw
  FROM @social_analytics.raw.s3_stage/weather/
  FILE_FORMAT = (FORMAT_NAME = social_analytics.raw.parquet_format)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO social_analytics.raw.iot_raw
  FROM @social_analytics.raw.s3_stage/iot/
  FILE_FORMAT = (FORMAT_NAME = social_analytics.raw.parquet_format)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO social_analytics.raw.traffic_raw
  FROM @social_analytics.raw.s3_stage/traffic/
  FILE_FORMAT = (FORMAT_NAME = social_analytics.raw.parquet_format)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO social_analytics.raw.news_raw
  FROM @social_analytics.raw.s3_stage/news/
  FILE_FORMAT = (FORMAT_NAME = social_analytics.raw.parquet_format)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO social_analytics.raw.stocks_raw
  FROM @social_analytics.raw.s3_stage/stocks/
  FILE_FORMAT = (FORMAT_NAME = social_analytics.raw.parquet_format)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
