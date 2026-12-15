
-- Question 03:
-- Quels sont les 10 quartiers les plus fréquentés
-- en nombre de départs de taxis ?

SELECT
    pickup_borough AS borough,
    pickup_zone AS zone,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    ROUND(AVG(average_trip_distance), 2) AS avg_trip_distance
FROM read_parquet('GOLD_FILES')
GROUP BY
    pickup_borough,
    pickup_zone
ORDER BY total_trips DESC
LIMIT 10;
