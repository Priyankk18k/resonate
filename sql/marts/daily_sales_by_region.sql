-- Query 1: completed orders and US dollar revenue per day and region.
BEGIN TRANSACTION;
DELETE FROM marts.daily_sales_by_region WHERE TRUE;
INSERT INTO marts.daily_sales_by_region (order_date, region, completed_orders, revenue_usd, orders_missing_fx)
SELECT order_date, COALESCE(region_at_order, 'UNKNOWN'), COUNT(*), COALESCE(SUM(order_total_usd), 0),
  COUNTIF(order_total_usd IS NULL)
FROM curated.fact_orders
WHERE order_status = 'completed'
GROUP BY 1, 2;
COMMIT TRANSACTION;
