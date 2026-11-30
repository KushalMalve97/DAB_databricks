CREATE OR REPLACE VIEW transport_v2.gold.fact_trips_coimbatore
AS (
SELECT *
FROM transport_v2.gold.fact_trips
WHERE city_id = 'TN01'
);