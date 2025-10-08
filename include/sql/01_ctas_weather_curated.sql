-- Adjust the source table name to match your Glue crawler result.
-- Two-stage UNNEST to be resilient to Glue inference.
-- Replace bronze table name 'bronze_weatherapi_json' if your name differs.
CREATE TABLE IF NOT EXISTS weather_db.curated_weather
WITH (
  format = 'PARQUET',
  external_location = 's3://<CURATED_BUCKET>/weather/curated/',
  partitioned_by = ARRAY['date']
) AS
WITH days AS (
  SELECT
    r.city,
    d
  FROM weather_db.bronze_raw r
  CROSS JOIN UNNEST(r.forecast.forecastday) AS t(d)
)
SELECT
  city                                  AS city,
  CAST(h.temp_c AS DOUBLE)              AS temperature_c,
  CAST(h.humidity AS DOUBLE)            AS humidity_pct,
  CAST(h.wind_kph AS DOUBLE)            AS wind_kph,
  CAST(h.gust_kph AS DOUBLE)            AS gust_kph,
  CAST(h.precip_mm AS DOUBLE)           AS precip_mm,
  CAST(substr(h.time, 1, 10) AS DATE)   AS date
FROM days
CROSS JOIN UNNEST(d.hour) AS th(h);
