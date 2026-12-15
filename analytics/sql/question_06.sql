
-- Question 06:
-- Quelles zones présentent les plus longues distances moyennes ?

SELECT
    pickup_borough AS borough,
    pickup_zone AS zone,
    SUM(total_trips) AS total_trips,
    ROUND(
        SUM(average_trip_distance * total_trips)
        / SUM(total_trips),
        2
    ) AS avg_trip_distance
FROM read_parquet('GOLD_FILES')
GROUP BY pickup_borough, pickup_zone
HAVING SUM(total_trips) >= 1000
ORDER BY avg_trip_distance DESC
LIMIT 10;
