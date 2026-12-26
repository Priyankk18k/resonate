-- Query 4: top 10 products by revenue per month. RANK keeps every product that ties for a place.
BEGIN TRANSACTION;
DELETE FROM marts.top_products_monthly WHERE TRUE;
INSERT INTO marts.top_products_monthly (month, product_rank, product_id, product_name, revenue_usd)
WITH sales AS (
  SELECT DATE_TRUNC(order_date, MONTH) AS month, product_id, SUM(line_total_usd) AS usd
  FROM curated.fact_order_lines WHERE order_status = 'completed' GROUP BY 1, 2
),
ranked AS (
  SELECT *, RANK() OVER (PARTITION BY month ORDER BY usd DESC) AS place FROM sales WHERE usd IS NOT NULL
)
SELECT r.month, r.place, r.product_id, p.product_name, r.usd
FROM ranked AS r LEFT JOIN curated.dim_product AS p ON p.product_id = r.product_id AND p.is_current
WHERE r.place <= 10;
COMMIT TRANSACTION;
