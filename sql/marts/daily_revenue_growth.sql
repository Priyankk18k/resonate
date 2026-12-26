-- Query 3: revenue growth against the previous calendar day. A day without orders counts as zero.
BEGIN TRANSACTION;
DELETE FROM marts.daily_revenue_growth WHERE TRUE;
INSERT INTO marts.daily_revenue_growth (order_date, revenue_usd, previous_revenue_usd, growth)
WITH bounds AS (SELECT MIN(order_date) AS first_day FROM curated.fact_orders),
days AS (
  SELECT day FROM bounds CROSS JOIN UNNEST(GENERATE_DATE_ARRAY(first_day, @run_date)) AS day
),
revenue AS (
  SELECT order_date, SUM(order_total_usd) AS usd FROM curated.fact_orders WHERE order_status = 'completed' GROUP BY 1
),
filled AS (SELECT day, COALESCE(usd, 0) AS usd FROM days LEFT JOIN revenue ON order_date = day),
compared AS (SELECT day, usd, LAG(usd) OVER (ORDER BY day) AS previous FROM filled)
SELECT day, usd, previous, CAST(SAFE_DIVIDE(usd - previous, previous) AS FLOAT64) FROM compared;
COMMIT TRANSACTION;
