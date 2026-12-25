SELECT CASE WHEN f.seats >= 3 THEN 'bulk' ELSE 'standard' END AS region,
       SUM(f.seats) AS revenue
FROM orders f
GROUP BY region
