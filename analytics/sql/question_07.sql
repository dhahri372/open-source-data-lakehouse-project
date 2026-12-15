-- Question 07:
-- Quels jours de la semaine enregistrent le plus de trajets ?

SELECT
    DAYOFWEEK(pickup_date) AS day_number,
    DAYNAME(pickup_date) AS day_name,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue
FROM read_parquet('GOLD_FILES')
GROUP BY day_number, day_name
ORDER BY total_trips DESC;