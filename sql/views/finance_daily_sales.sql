-- Finance: daily sales with PROVISIONAL or FINAL for every date.
SELECT s.order_date, s.region, s.completed_orders, s.revenue_usd, s.orders_missing_fx,
  p.status, p.status_reason, p.revision, p.refreshed_at
FROM marts.daily_sales_by_region AS s
LEFT JOIN ops.partition_status AS p ON p.dataset = 'fact_orders' AND p.partition_date = s.order_date
