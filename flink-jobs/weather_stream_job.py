from pyflink.table import EnvironmentSettings, TableEnvironment

# Step 1: Environment setup (streaming mode)
env_settings = EnvironmentSettings.in_streaming_mode()
table_env = TableEnvironment.create(env_settings)

# Step 2: Add Kafka connector JAR
table_env.get_config().set(
    "pipeline.jars",
    "file:///opt/flink/jobs/lib/flink-sql-connector-kafka-3.0.2-1.18.jar"
)

# Step 3: Source table - reads from Kafka 'weather' topic
table_env.execute_sql("""
    CREATE TABLE weather_source (
        source STRING,
        `timestamp` STRING,
        city STRING,
        temperature DOUBLE,
        humidity INT,
        weather_condition STRING,
        wind_speed DOUBLE,
        proc_time AS PROCTIME()
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'weather',
        'properties.bootstrap.servers' = 'kafka:29092',
        'properties.group.id' = 'flink-weather-group',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true'
    )
""")

# Step 4: Sink table - writes results to a print sink (just for this initial test)
# This is replaced by the JDBC/RDS sink in all_sources_to_rds_job.py
table_env.execute_sql("""
    CREATE TABLE weather_sink (
        window_start TIMESTAMP(3),
        window_end TIMESTAMP(3),
        city STRING,
        avg_temperature DOUBLE,
        avg_humidity DOUBLE,
        record_count BIGINT
    ) WITH (
        'connector' = 'print'
    )
""")

# Step 5: ENRICHMENT + WINDOWING + AGGREGATION
# Aggregate weather data into 1-minute tumbling windows, grouped by city
table_env.execute_sql("""
    INSERT INTO weather_sink
    SELECT
        window_start,
        window_end,
        city,
        AVG(temperature) AS avg_temperature,
        AVG(CAST(humidity AS DOUBLE)) AS avg_humidity,
        COUNT(*) AS record_count
    FROM TABLE(
        TUMBLE(TABLE weather_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE)
    )
    GROUP BY window_start, window_end, city
""").wait()
