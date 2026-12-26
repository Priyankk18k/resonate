-- Query 6: monthly revenue by region at the time of each order, next to revenue by current region.
BEGIN TRANSACTION;
DELETE FROM marts.monthly_revenue_by_region WHERE TRUE;
INSERT INTO marts.monthly_revenue_by_region (month, region, revenue_by_region_at_order, revenue_by_current_region)
WITH sales AS (
  SELECT DATE_TRUNC(o.order_date, MONTH) AS month, COALESCE(o.region_at_order, 'UNKNOWN') AS then_region,
    COALESCE(c.region, 'UNKNOWN') AS now_region, o.order_total_usd AS usd
  FROM curated.fact_orders AS o
  LEFT JOIN curated.dim_customer AS c ON c.customer_token = o.customer_token AND c.is_current
  WHERE o.order_status = 'completed'
),
both_views AS (
  SELECT month, then_region AS region, usd AS then_usd, 0 AS now_usd FROM sales
  UNION ALL
  SELECT month, now_region, 0, usd FROM sales
)
SELECT month, region, COALESCE(SUM(then_usd), 0), COALESCE(SUM(now_usd), 0) FROM both_views GROUP BY 1, 2;
COMMIT TRANSACTION;
