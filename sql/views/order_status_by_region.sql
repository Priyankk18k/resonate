-- Operations: order status by region, refreshed by every hourly run.
SELECT order_date, COALESCE(region_at_order, 'UNKNOWN') AS region, order_status, COUNT(*) AS orders,
  MAX(updated_at) AS latest_update
FROM curated.fact_orders
WHERE order_status IS NOT NULL
GROUP BY 1, 2, 3
