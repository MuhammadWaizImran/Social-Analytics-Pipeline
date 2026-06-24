{{ config(materialized='view') }}

SELECT
    device_id,
    avg_temperature,
    avg_humidity,
    avg_battery,
    record_count,
    window_start,
    window_end,
    CASE WHEN avg_battery < 20 THEN TRUE ELSE FALSE END AS low_battery_alert
FROM {{ source('raw', 'iot_raw') }}
