-- Publishes one run. Everything commits together or not at all, and running it twice changes nothing.
DECLARE dates ARRAY<DATE>;

BEGIN TRANSACTION;

ASSERT NOT EXISTS (
  SELECT 1 FROM staging.orders WHERE run_id != @run_id
  UNION ALL
  SELECT 1 FROM staging.order_lines WHERE run_id != @run_id
) AS 'staging holds another run';

-- Out-of-order protection: skip dates already published by a run that started later and so saw more data.
SET dates = (
  SELECT ARRAY_AGG(d) FROM UNNEST(@order_dates) AS d
  WHERE d NOT IN (
    SELECT partition_date FROM ops.partition_status
    WHERE dataset = 'fact_orders' AND processed_at > @processed_at)
);

-- Customer and product history (SCD type 2). All versions of each incoming member are put in order again, so a
-- snapshot that arrives late slots into the past. An inferred member is replaced by its first real version.
MERGE curated.dim_customer AS T
USING (
  WITH versions AS (
    SELECT customer_token, region, segment, marketing_consent, extra_attributes, updated_at AS source_updated_at, batch AS source_batch
    FROM staging.customers
    UNION ALL
    SELECT customer_token, region, segment, marketing_consent, extra_attributes, source_updated_at, source_batch
    FROM curated.dim_customer
    WHERE NOT is_inferred AND customer_token IN (SELECT customer_token FROM staging.customers)
  ),
  newest AS (
    SELECT * FROM versions WHERE TRUE
    QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_token, source_updated_at ORDER BY source_batch DESC) = 1
  )
  SELECT *,
    IF(ROW_NUMBER() OVER (PARTITION BY customer_token ORDER BY source_updated_at) = 1,
      TIMESTAMP '1900-01-01 00:00:00+00', source_updated_at) AS valid_from,
    LEAD(source_updated_at) OVER (PARTITION BY customer_token ORDER BY source_updated_at) AS valid_to
  FROM newest
) AS S
ON T.customer_token = S.customer_token AND T.valid_from = S.valid_from
WHEN MATCHED AND (
  T.is_inferred
  OR T.region IS DISTINCT FROM S.region
  OR T.segment IS DISTINCT FROM S.segment
  OR T.marketing_consent IS DISTINCT FROM S.marketing_consent
  OR T.extra_attributes IS DISTINCT FROM S.extra_attributes
  OR T.source_updated_at IS DISTINCT FROM S.source_updated_at
  OR T.valid_to IS DISTINCT FROM S.valid_to
) THEN UPDATE SET
  region = S.region, segment = S.segment, marketing_consent = S.marketing_consent, extra_attributes = S.extra_attributes,
  source_updated_at = S.source_updated_at, source_batch = S.source_batch, valid_to = S.valid_to,
  is_current = S.valid_to IS NULL, is_inferred = FALSE, run_id = @run_id
WHEN NOT MATCHED THEN INSERT (
  customer_token, region, segment, marketing_consent, extra_attributes,
  source_updated_at, source_batch, valid_from, valid_to, is_current, is_inferred, run_id
) VALUES (
  S.customer_token, S.region, S.segment, S.marketing_consent, S.extra_attributes,
  S.source_updated_at, S.source_batch, S.valid_from, S.valid_to, S.valid_to IS NULL, FALSE, @run_id
);

MERGE curated.dim_product AS T
USING (
  WITH versions AS (
    SELECT product_id, product_name, category, list_price, updated_at AS source_updated_at, batch AS source_batch
    FROM staging.products
    UNION ALL
    SELECT product_id, product_name, category, list_price, source_updated_at, source_batch
    FROM curated.dim_product
    WHERE NOT is_inferred AND product_id IN (SELECT product_id FROM staging.products)
  ),
  newest AS (
    SELECT * FROM versions WHERE TRUE
    QUALIFY ROW_NUMBER() OVER (PARTITION BY product_id, source_updated_at ORDER BY source_batch DESC) = 1
  )
  SELECT *,
    IF(ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY source_updated_at) = 1,
      TIMESTAMP '1900-01-01 00:00:00+00', source_updated_at) AS valid_from,
    LEAD(source_updated_at) OVER (PARTITION BY product_id ORDER BY source_updated_at) AS valid_to
  FROM newest
) AS S
ON T.product_id = S.product_id AND T.valid_from = S.valid_from
WHEN MATCHED AND (
  T.is_inferred
  OR T.product_name IS DISTINCT FROM S.product_name
  OR T.category IS DISTINCT FROM S.category
  OR T.list_price IS DISTINCT FROM S.list_price
  OR T.source_updated_at IS DISTINCT FROM S.source_updated_at
  OR T.valid_to IS DISTINCT FROM S.valid_to
) THEN UPDATE SET
  product_name = S.product_name, category = S.category, list_price = S.list_price,
  source_updated_at = S.source_updated_at, source_batch = S.source_batch, valid_to = S.valid_to,
  is_current = S.valid_to IS NULL, is_inferred = FALSE, run_id = @run_id
WHEN NOT MATCHED THEN INSERT (
  product_id, product_name, category, list_price,
  source_updated_at, source_batch, valid_from, valid_to, is_current, is_inferred, run_id
) VALUES (
  S.product_id, S.product_name, S.category, S.list_price,
  S.source_updated_at, S.source_batch, S.valid_from, S.valid_to, S.valid_to IS NULL, FALSE, @run_id
);

-- Members that appear in orders before any file describes them.
MERGE curated.dim_customer AS T
USING (SELECT DISTINCT customer_token FROM staging.orders WHERE customer_token IS NOT NULL) AS S
ON T.customer_token = S.customer_token
WHEN NOT MATCHED THEN INSERT (customer_token, valid_from, is_current, is_inferred, run_id)
VALUES (S.customer_token, TIMESTAMP '1900-01-01 00:00:00+00', TRUE, TRUE, @run_id);

MERGE curated.dim_product AS T
USING (SELECT DISTINCT product_id FROM staging.order_lines WHERE product_id IS NOT NULL) AS S
ON T.product_id = S.product_id
WHEN NOT MATCHED THEN INSERT (product_id, valid_from, is_current, is_inferred, run_id)
VALUES (S.product_id, TIMESTAMP '1900-01-01 00:00:00+00', TRUE, TRUE, @run_id);

-- Each run delivers complete dates, so rows that are no longer there are removed.
MERGE curated.fact_orders AS T
USING (SELECT * FROM staging.orders WHERE order_date IN UNNEST(dates)) AS S
ON T.order_id = S.order_id AND T.order_date = S.order_date
WHEN MATCHED THEN UPDATE SET
  customer_token = S.customer_token,
  order_status = S.order_status,
  currency = S.currency,
  order_total = S.order_total,
  order_total_usd = S.order_total_usd,
  fx_rate = S.fx_rate,
  fx_status = S.fx_status,
  item_total = S.item_total,
  line_count = S.line_count,
  reconciliation_status = S.reconciliation_status,
  region_at_order = S.region_at_order,
  segment_at_order = S.segment_at_order,
  customer_status = S.customer_status,
  created_at = S.created_at,
  updated_at = S.updated_at,
  order_batch = S.order_batch,
  run_id = S.run_id
WHEN NOT MATCHED BY TARGET THEN INSERT (
  order_id, order_date, customer_token, order_status, currency, order_total, order_total_usd, fx_rate,
  fx_status, item_total, line_count, reconciliation_status, region_at_order, segment_at_order,
  customer_status, created_at, updated_at, order_batch, run_id
) VALUES (
  S.order_id, S.order_date, S.customer_token, S.order_status, S.currency, S.order_total,
  S.order_total_usd, S.fx_rate, S.fx_status, S.item_total, S.line_count, S.reconciliation_status,
  S.region_at_order, S.segment_at_order, S.customer_status, S.created_at, S.updated_at, S.order_batch,
  S.run_id
)
WHEN NOT MATCHED BY SOURCE AND T.order_date IN UNNEST(dates) THEN DELETE;

MERGE curated.fact_order_lines AS T
USING (SELECT * FROM staging.order_lines WHERE order_date IN UNNEST(dates)) AS S
ON T.order_id = S.order_id AND T.item_id = S.item_id AND T.order_date = S.order_date
WHEN MATCHED THEN UPDATE SET
  customer_token = S.customer_token,
  product_id = S.product_id,
  quantity = S.quantity,
  unit_price = S.unit_price,
  line_total = S.line_total,
  line_total_usd = S.line_total_usd,
  currency = S.currency,
  order_status = S.order_status,
  product_name = S.product_name,
  category = S.category,
  product_status = S.product_status,
  updated_at = S.updated_at,
  item_batch = S.item_batch,
  run_id = S.run_id
WHEN NOT MATCHED BY TARGET THEN INSERT (
  order_id, item_id, order_date, customer_token, product_id, quantity, unit_price, line_total,
  line_total_usd, currency, order_status, product_name, category, product_status, updated_at, item_batch,
  run_id
) VALUES (
  S.order_id, S.item_id, S.order_date, S.customer_token, S.product_id, S.quantity, S.unit_price,
  S.line_total, S.line_total_usd, S.currency, S.order_status, S.product_name, S.category,
  S.product_status, S.updated_at, S.item_batch, S.run_id
)
WHEN NOT MATCHED BY SOURCE AND T.order_date IN UNNEST(dates) THEN DELETE;

-- A published date is provisional until sql/finalize.sql closes it. Changing a final date reopens it.
MERGE ops.partition_status AS T
USING (
  WITH counts AS (
    SELECT 'fact_orders' AS dataset, order_date, COUNT(*) AS n FROM staging.orders GROUP BY order_date
    UNION ALL
    SELECT 'fact_order_lines', order_date, COUNT(*) FROM staging.order_lines GROUP BY order_date
  )
  SELECT name AS dataset, d AS partition_date, COALESCE(c.n, 0) AS row_count,
    IF(EXISTS (SELECT 1 FROM ops.dq_results WHERE run_id = @run_id AND NOT passed),
      'passed_with_warnings', 'passed') AS dq_result
  FROM UNNEST(dates) AS d
  CROSS JOIN UNNEST(['fact_orders', 'fact_order_lines']) AS name
  LEFT JOIN counts AS c ON c.dataset = name AND c.order_date = d
) AS S
ON T.dataset = S.dataset AND T.partition_date = S.partition_date
WHEN MATCHED THEN UPDATE SET
  status_reason = CASE WHEN T.run_id = @run_id THEN T.status_reason
    WHEN T.finalized_at IS NOT NULL THEN 'reopened by a late change' ELSE 'correction window open' END,
  status = IF(T.run_id = @run_id, T.status, 'PROVISIONAL'),
  revision = IF(T.run_id = @run_id, T.revision, T.revision + 1),
  row_count = S.row_count, dq_result = S.dq_result, processed_at = @processed_at,
  refreshed_at = CURRENT_TIMESTAMP(), run_id = @run_id
WHEN NOT MATCHED THEN INSERT (
  dataset, partition_date, status, status_reason, row_count, dq_result, processed_at, refreshed_at, revision, run_id
) VALUES (
  S.dataset, S.partition_date, 'PROVISIONAL', 'correction window open', S.row_count, S.dq_result, @processed_at,
  CURRENT_TIMESTAMP(), 1, @run_id
);

MERGE ops.pipeline_runs AS T
USING (SELECT @run_id AS run_id) AS S
ON T.run_id = S.run_id
WHEN NOT MATCHED THEN INSERT (run_id, processed_at, published_at, date_count)
VALUES (@run_id, @processed_at, CURRENT_TIMESTAMP(), COALESCE(ARRAY_LENGTH(dates), 0));

COMMIT TRANSACTION;
