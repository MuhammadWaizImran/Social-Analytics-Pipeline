-- Run this against your RDS PostgreSQL instance (Phase 5, Step 5.3 of the guide)
-- psql -h YOUR_RDS_ENDPOINT -U postgres -d postgres -f docs/rds_schema.sql

CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100),
    avg_temperature FLOAT,
    avg_humidity FLOAT,
    record_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS iot_data (
    id SERIAL PRIMARY KEY,
    device_id VARCHAR(50),
    avg_temperature FLOAT,
    avg_humidity FLOAT,
    avg_battery FLOAT,
    record_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS traffic_data (
    id SERIAL PRIMARY KEY,
    avg_current_speed FLOAT,
    avg_free_flow_speed FLOAT,
    record_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS news_data (
    id SERIAL PRIMARY KEY,
    source_name VARCHAR(100),
    article_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS stocks_data (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(20),
    avg_price FLOAT,
    record_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);
