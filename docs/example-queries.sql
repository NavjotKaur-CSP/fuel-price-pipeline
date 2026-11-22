-- Example queries for analysts and the ML application (connect as ml_reader).
-- docker compose exec warehouse psql -U ml_reader -d fuel

-- 1. Brand ranking per fuel and quarter
SELECT snapshot_id, fuel, brand_group, avg_price, price_rank, stations
FROM mart.brand_quarterly
ORDER BY snapshot_id, fuel, price_rank NULLS LAST;

-- 2. Monthly average price per fuel in 2022 (national, station-weighted)
SELECT date_trunc('month', date)::date AS month, fuel,
       round((sum(avg_price * stations) / sum(stations))::numeric, 4) AS avg_price
FROM mart.region_daily_price
GROUP BY 1, 2
ORDER BY 1, 2;

-- 3. Most expensive and cheapest postcode zone for diesel per quarter
SELECT snapshot_id, postcode_zone, round(avg(avg_price)::numeric, 4) AS avg_diesel
FROM mart.region_daily_price
WHERE fuel = 'diesel' AND postcode_zone <> 'unknown'
GROUP BY 1, 2
ORDER BY 1, 3;

-- 4. Training data for the ML model: latest quarter only
SELECT *
FROM mart.station_features
WHERE snapshot_id = (SELECT max(snapshot_id) FROM mart.station_features);
