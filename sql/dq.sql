-- Data quality gate. Runs on staging, before anything is published. Results are kept even when the gate fails.
DELETE FROM ops.dq_results WHERE run_id = @run_id;

INSERT INTO ops.dq_results (run_id, check_name, severity, observed, allowed, passed, checked_at)
WITH closed AS (  -- dates whose items file is past its latest arrival time
  SELECT * FROM staging.orders
  WHERE @processed_at >= TIMESTAMP_ADD(TIMESTAMP(order_date), INTERVAL 32 HOUR)
),
daily AS (
  SELECT order_date, COUNT(*) AS n FROM staging.orders
  WHERE order_id IS NOT NULL AND order_date < DATE(@processed_at) GROUP BY order_date
),
usual AS (
  SELECT d.order_date, d.n, COUNT(f.order_id) / NULLIF(COUNT(DISTINCT f.order_date), 0) AS expected
  FROM daily AS d
  JOIN curated.fact_orders AS f
    ON f.order_date >= DATE_SUB(d.order_date, INTERVAL 7 DAY) AND f.order_date < d.order_date
  GROUP BY d.order_date, d.n
),
snapshots AS (SELECT batch, COUNT(*) AS n, MAX(updated_at) AS newest FROM staging.customers GROUP BY batch),
coverage AS (  -- compared with the customers known at the time, so replaying an old snapshot is fine
  SELECT s.batch, s.n / COUNT(DISTINCT c.customer_token) AS share
  FROM snapshots AS s JOIN curated.dim_customer AS c ON c.source_updated_at <= s.newest
  GROUP BY s.batch, s.n
),
checks AS (
  SELECT 'orders_unique' AS check_name, 'error' AS severity,
    CAST(COUNT(*) - COUNT(DISTINCT order_id) AS FLOAT64) AS observed, 0.0 AS allowed FROM staging.orders
  UNION ALL
  SELECT 'order_lines_unique', 'error',
    CAST(COUNT(*) - COUNT(DISTINCT CONCAT(order_id, '|', item_id)) AS FLOAT64), 0.0 FROM staging.order_lines
  UNION ALL
  SELECT 'orders_not_null', 'error', CAST(COUNTIF(order_id IS NULL OR order_date IS NULL OR (
    reconciliation_status != 'order_pending'
    AND (customer_token IS NULL OR order_status IS NULL OR order_total IS NULL))) AS FLOAT64), 0.0
  FROM staging.orders
  UNION ALL
  SELECT 'amounts_in_range', 'error',
    CAST(COUNTIF(quantity < 1 OR unit_price < 0 OR line_total != quantity * unit_price) AS FLOAT64), 0.0
  FROM staging.order_lines
  UNION ALL
  SELECT 'usd_explained', 'error',  -- a missing dollar value must always be flagged
    CAST(COUNTIF(fx_status = 'ok' AND order_total_usd IS NULL) AS FLOAT64), 0.0 FROM staging.orders
  UNION ALL
  SELECT 'lines_have_orders', 'error', CAST(COUNTIF(o.order_id IS NULL) AS FLOAT64), 0.0
  FROM staging.order_lines AS l LEFT JOIN staging.orders AS o ON o.order_id = l.order_id
  UNION ALL
  SELECT 'reconciliation_mismatch_share', 'error',
    COALESCE(SAFE_DIVIDE(COUNTIF(reconciliation_status = 'mismatch'), COUNT(*)), 0.0), 0.05 FROM closed
  UNION ALL
  SELECT 'customer_snapshot_shrinkage', 'error', COALESCE(1 - MIN(share), 0.0), 0.1 FROM coverage
  UNION ALL
  SELECT 'pending_share', 'warn', COALESCE(SAFE_DIVIDE(
    COUNTIF(reconciliation_status IN ('items_pending', 'order_pending')), COUNT(*)), 0.0), 0.02 FROM closed
  UNION ALL
  SELECT 'missing_fx', 'warn', CAST(COUNTIF(fx_status = 'missing') AS FLOAT64), 0.0 FROM closed
  UNION ALL
  SELECT 'freshness_hours', 'warn',
    COALESCE(TIMESTAMP_DIFF(@processed_at, MAX(updated_at), MINUTE) / 60, 0.0), 2.0 FROM staging.orders
  UNION ALL
  SELECT 'volume_anomaly', 'warn', COALESCE(MAX(ABS(n / expected - 1)), 0.0), 0.5 FROM usual
)
SELECT @run_id, check_name, severity, observed, allowed, observed <= allowed, CURRENT_TIMESTAMP() FROM checks;

ASSERT NOT EXISTS (
  SELECT 1 FROM ops.dq_results WHERE run_id = @run_id AND severity = 'error' AND NOT passed
) AS 'data quality gate failed, see ops.dq_results';
