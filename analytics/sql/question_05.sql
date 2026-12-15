-- Question 05:
-- Quels arrondissements génèrent le plus de revenus ?

SELECT
    pickup_borough AS borough,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    ROUND(
        SUM(total_revenue) / SUM(total_trips),
        2
    ) AS revenue_per_trip
FROM read_parquet('GOLD_FILES')
GROUP BY pickup_borough
ORDER BY total_revenue DESC;