import os
from pyflink.table import EnvironmentSettings, TableEnvironment
from dotenv import load_dotenv

load_dotenv()

env_settings = EnvironmentSettings.in_streaming_mode()
table_env = TableEnvironment.create(env_settings)

table_env.get_config().set(
    "pipeline.jars",
    "file:///opt/flink/jobs/lib/flink-sql-connector-kafka-3.0.2-1.18.jar;"
    "file:///opt/flink/jobs/lib/flink-connector-jdbc-3.1.2-1.18.jar;"
    "file:///opt/flink/jobs/lib/postgresql-42.7.1.jar"
)

RDS_HOST = os.getenv("RDS_HOST", "YOUR_RDS_ENDPOINT")
RDS_DB = os.getenv("RDS_DB", "postgres")
RDS_USER = os.getenv("RDS_USER", "postgres")
RDS_PASSWORD = os.getenv("RDS_PASSWORD", "YourStrongPassword123!")
RDS_URL = f"jdbc:postgresql://{RDS_HOST}:5432/{RDS_DB}"

# ---- SOURCES (Kafka) ----

table_env.execute_sql(f"""
    CREATE TABLE weather_source (
        source STRING, `timestamp` STRING, city STRING,
        temperature DOUBLE, humidity INT, weather_condition STRING, wind_speed DOUBLE,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='weather','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

table_env.execute_sql(f"""
    CREATE TABLE iot_source (
        source STRING, `timestamp` STRING, device_id STRING,
        temperature DOUBLE, humidity DOUBLE, motion_detected BOOLEAN, battery_level DOUBLE,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='iot','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

table_env.execute_sql(f"""
    CREATE TABLE traffic_source (
        source STRING, `timestamp` STRING, current_speed DOUBLE,
        free_flow_speed DOUBLE, confidence DOUBLE, road_closure BOOLEAN,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='traffic','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

table_env.execute_sql(f"""
    CREATE TABLE news_source (
        source STRING, `timestamp` STRING, title STRING,
        source_name STRING, published_at STRING, url STRING,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='news','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

table_env.execute_sql(f"""
    CREATE TABLE stocks_source (
        source STRING, `timestamp` STRING, symbol STRING,
        price STRING, change_percent STRING,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='stocks','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

# ---- SINKS (RDS / JDBC only — matches architecture diagram: Flink -> RDS directly) ----

table_env.execute_sql(f"""
    CREATE TABLE weather_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3), city STRING,
        avg_temperature DOUBLE, avg_humidity DOUBLE, record_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'weather_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

table_env.execute_sql(f"""
    CREATE TABLE iot_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3), device_id STRING,
        avg_temperature DOUBLE, avg_humidity DOUBLE, avg_battery DOUBLE, record_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'iot_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

table_env.execute_sql(f"""
    CREATE TABLE traffic_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3),
        avg_current_speed DOUBLE, avg_free_flow_speed DOUBLE, record_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'traffic_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

table_env.execute_sql(f"""
    CREATE TABLE news_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3),
        source_name STRING, article_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'news_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

table_env.execute_sql(f"""
    CREATE TABLE stocks_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3),
        symbol STRING, avg_price DOUBLE, record_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'stocks_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

# ---- STATEMENT SET: run all inserts together as one Flink job ----
stmt_set = table_env.create_statement_set()

stmt_set.add_insert_sql("""
    INSERT INTO weather_rds_sink
    SELECT window_start, window_end, city, AVG(temperature), AVG(CAST(humidity AS DOUBLE)), COUNT(*)
    FROM TABLE(TUMBLE(TABLE weather_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end, city
""")

stmt_set.add_insert_sql("""
    INSERT INTO iot_rds_sink
    SELECT window_start, window_end, device_id, AVG(temperature), AVG(humidity), AVG(battery_level), COUNT(*)
    FROM TABLE(TUMBLE(TABLE iot_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end, device_id
""")

stmt_set.add_insert_sql("""
    INSERT INTO traffic_rds_sink
    SELECT window_start, window_end, AVG(current_speed), AVG(free_flow_speed), COUNT(*)
    FROM TABLE(TUMBLE(TABLE traffic_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end
""")

stmt_set.add_insert_sql("""
    INSERT INTO news_rds_sink
    SELECT window_start, window_end, source_name, COUNT(*)
    FROM TABLE(TUMBLE(TABLE news_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end, source_name
""")

stmt_set.add_insert_sql("""
    INSERT INTO stocks_rds_sink
    SELECT window_start, window_end, symbol, AVG(CAST(price AS DOUBLE)), COUNT(*)
    FROM TABLE(TUMBLE(TABLE stocks_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end, symbol
""")

stmt_set.execute().wait()
