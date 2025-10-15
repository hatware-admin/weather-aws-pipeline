ALTER TABLE weather_db.bronze_curated
  DROP IF EXISTS PARTITION (date = DATE '{{ ds }}');

INSERT INTO weather_db.curated
SELECT
  CAST(h.temp_c   AS DOUBLE)           AS temperature_c,
  CAST(h.humidity AS DOUBLE)           AS humidity_pct,
  CAST(h.wind_kph AS DOUBLE)           AS wind_kph,
  CAST(h.gust_kph AS DOUBLE)           AS gust_kph,
  CAST(h.precip_mm AS DOUBLE)          AS precip_mm,
  CAST(substr(h.time,1,10) AS DATE)    AS date,
  r.city                               AS city
FROM weather_db.bronze_raw r
CROSS JOIN UNNEST(r.forecast.forecastday) AS t(d)
CROSS JOIN UNNEST(d.hour) AS th(h)
WHERE CAST(substr(h.time,1,10) AS DATE) = DATE '{{ ds }}';