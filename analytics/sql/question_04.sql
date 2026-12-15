-- Question 04:
-- Quelles sont les 10 heures les plus chargées ?

SELECT
    pickup_hour,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue
FROM read_parquet('GOLD_FILES')
GROUP BY pickup_hour
ORDER BY total_trips DESC
LIMIT 10;