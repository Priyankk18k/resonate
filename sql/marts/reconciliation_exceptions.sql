-- Query 5: orders that do not reconcile. Items may arrive until 08:00 UTC the next day, so newer dates are left out.
BEGIN TRANSACTION;
DELETE FROM marts.reconciliation_exceptions WHERE TRUE;
INSERT INTO marts.reconciliation_exceptions (order_id, order_date, reconciliation_status, currency, order_total, item_total, difference, run_id)
SELECT order_id, order_date, reconciliation_status, currency, order_total, item_total,
  COALESCE(item_total, 0) - COALESCE(order_total, 0), run_id
FROM curated.fact_orders
WHERE reconciliation_status != 'matched'
  AND @processed_at >= TIMESTAMP_ADD(TIMESTAMP(order_date), INTERVAL 32 HOUR);
COMMIT TRANSACTION;
