-- Query 2: customers with more than five orders in the 30 days ending on the run date. All statuses count.
BEGIN TRANSACTION;
DELETE FROM marts.frequent_customers WHERE TRUE;
INSERT INTO marts.frequent_customers (customer_token, orders, last_order_date)
SELECT customer_token, COUNT(*), MAX(order_date)
FROM curated.fact_orders
WHERE order_date > DATE_SUB(@run_date, INTERVAL 30 DAY) AND order_date <= @run_date 
  AND customer_token IS NOT NULL AND customer_token != 'erased' -- stands for all deleted customers together
GROUP BY customer_token
HAVING COUNT(*) > 5;
COMMIT TRANSACTION;
