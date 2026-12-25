WITH plans AS (
    SELECT plan_id, region FROM dim_plans WHERE active = TRUE
)
SELECT p.region AS region, SUM(f.seats) AS revenue
FROM orders f
LEFT JOIN plans p ON p.plan_id = f.plan_id
WHERE f.seats IS NOT NULL
GROUP BY p.region
