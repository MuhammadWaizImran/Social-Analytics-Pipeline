{{ config(materialized='table') }}

SELECT
    w.city,
    DATE(w.window_start) AS report_date,
    AVG(w.avg_temperature) AS daily_avg_temp,
    AVG(w.avg_humidity) AS daily_avg_humidity,
    w.temperature_category,
    COUNT(DISTINCT i.device_id) AS active_iot_devices
FROM {{ ref('stg_weather') }} w
LEFT JOIN {{ ref('stg_iot') }} i
    ON DATE(w.window_start) = DATE(i.window_start)
GROUP BY w.city, DATE(w.window_start), w.temperature_category
