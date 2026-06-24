{{ config(materialized='view') }}

SELECT
    city,
    avg_temperature,
    avg_humidity,
    record_count,
    window_start,
    window_end,
    CASE
        WHEN avg_temperature > 35 THEN 'hot'
        WHEN avg_temperature < 15 THEN 'cold'
        ELSE 'moderate'
    END AS temperature_category
FROM {{ source('raw', 'weather_raw') }}
