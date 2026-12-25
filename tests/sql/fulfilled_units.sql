SELECT f.fulfillment_region AS region, COUNT(f.seats) AS revenue
FROM orders f
WHERE f.fulfillment_region IS NOT NULL
GROUP BY f.fulfillment_region
