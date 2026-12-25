SELECT f.fulfillment_region AS region, SUM(f.seats) AS revenue
FROM orders f
GROUP BY f.fulfillment_region
HAVING SUM(f.seats) > 2
