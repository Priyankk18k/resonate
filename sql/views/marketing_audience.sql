-- Query 8: only customers whose latest known consent is Y. A view, so a withdrawal counts as soon as it is loaded.
SELECT customer_token, region, segment
FROM curated.dim_customer
WHERE is_current AND NOT is_inferred AND marketing_consent = 'Y'
