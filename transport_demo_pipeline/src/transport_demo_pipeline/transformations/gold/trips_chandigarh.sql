CREATE OR REPLACE VIEW transport_v2.gold.fact_trips_chandigarh
AS (
SELECT *
FROM transport_v2.gold.fact_trips
WHERE city_id = 'CH01'
);




