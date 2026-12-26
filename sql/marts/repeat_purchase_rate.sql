-- Query 7: share of customers with two or more completed orders in a rolling 30 days, by current segment.
BEGIN TRANSACTION;
DELETE FROM marts.repeat_purchase_rate WHERE TRUE;
INSERT INTO marts.repeat_purchase_rate (order_date, segment, customers, repeat_customers, repeat_rate)
WITH purchases AS (
  SELECT customer_token, order_date, COUNT(*) AS n
  FROM curated.fact_orders WHERE order_status = 'completed' AND customer_token != 'erased' GROUP BY 1, 2
),
days AS (SELECT DISTINCT order_date AS day FROM purchases),
windows AS (
  SELECT d.day, p.customer_token, SUM(p.n) AS n
  FROM days AS d JOIN purchases AS p
    ON p.order_date > DATE_SUB(d.day, INTERVAL 30 DAY) AND p.order_date <= d.day
  GROUP BY 1, 2
)
SELECT w.day, COALESCE(c.segment, 'UNKNOWN'), COUNT(*), COUNTIF(w.n >= 2), COUNTIF(w.n >= 2) / COUNT(*)
FROM windows AS w LEFT JOIN curated.dim_customer AS c ON c.customer_token = w.customer_token AND c.is_current
GROUP BY 1, 2;
COMMIT TRANSACTION;
