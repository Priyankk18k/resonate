-- Keeps the newest contact details per customer. Runs under its own service account.
MERGE pii_vault.customers AS T
USING (
  SELECT * FROM pii_vault.customers_incoming WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, batch DESC) = 1
) AS S
ON T.customer_id = S.customer_id
WHEN MATCHED AND (S.updated_at > T.updated_at OR (S.updated_at = T.updated_at AND S.batch > T.batch)) THEN UPDATE SET
  customer_token = S.customer_token, name = S.name, email = S.email, phone = S.phone, address = S.address,
  updated_at = S.updated_at, batch = S.batch
WHEN NOT MATCHED THEN INSERT (customer_token, customer_id, name, email, phone, address, updated_at, batch)
VALUES (S.customer_token, S.customer_id, S.name, S.email, S.phone, S.address, S.updated_at, S.batch);

DELETE FROM pii_vault.customers_incoming WHERE TRUE;
