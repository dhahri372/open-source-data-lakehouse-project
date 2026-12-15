
-- Question 01:
-- Quels sont les 10 jours qui génèrent le plus de revenus ?

SELECT
    pickup_date,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue
FROM read_parquet('GOLD_FILES')
GROUP BY pickup_date
ORDER BY total_revenue DESC
LIMIT 10;
