# Demo scenarios

How to trigger each scenario and what to check. Results are added here after the run on Google Cloud.
Set `PROJECT`, `REGION` and the `airflow` function as in the [runbook](../runbook.md), then:

```bash
job() { gcloud run jobs execute "$1" --project $PROJECT --region $REGION --wait --args="^@^$2"; }
API=$(gcloud run services describe orders-api --project $PROJECT --region $REGION --format='value(status.url)')
analyst() {  # runs a query as the test analyst (setting test_analyst_operator)
  curl -s "https://bigquery.googleapis.com/bigquery/v2/projects/$PROJECT/queries" -H 'Content-Type: application/json' \
    -H "Authorization: Bearer $(gcloud auth print-access-token --impersonate-service-account=test-analyst@$PROJECT.iam.gserviceaccount.com)" \
    -d "{\"query\": \"$1\", \"useLegacySql\": false, \"location\": \"$REGION\"}"
}
admin() { curl -s -H "Authorization: Bearer $(gcloud secrets versions access latest --secret orders-api-admin-token --project $PROJECT)" -H 'Content-Type: application/json' "$@"; }
```

Set `orders_api_min_instances = 1` before scenarios 2 and 4. `D` is a date such as 2026-12-20.

| # | Trigger | Check | Result |
|---|---|---|---|
| 1 | `job orders-extractor "--logical-date@DT00:00:00Z@--window-minutes@3240@--run-id@demo@--kill-after-page@50"`, then the same without the last two values | No `_SUCCESS` after the first run. The second logs `resuming` with 50 pages, then publishes | Pending |
| 2 | `admin -X PUT $API/admin/chaos -d '{"rate_429": 0.3, "rate_5xx": 0.1}'`, for one hour. Reset with `-d '{}'` | `API retries by reason` on the dashboard. Every run succeeds, or fails with an alert | Pending |
| 3 | `airflow dags trigger backfill_orders` for 14 days | Order counts per day are the same before and after | Pending |
| 4 | `admin -X POST $API/admin/orders/ORD-n/status -d '{"order_status": "refunded"}'` for an order from 20 days ago | `curated.fact_orders`, `marts.finance_daily_sales` and a higher `revision` in `ops.partition_status` | Pending |
| 5 | Pause the `file-generator` schedule for 5 hours. `job file-generator "--force@order_items@--date@D-4@--correct"` | `items_pending` and PROVISIONAL first, then rebuilt. Day D-4 has a new revision | Pending |
| 6 | Happens daily: some customers and products are sold before they are listed | `SELECT is_inferred, COUNT(*) FROM curated.dim_customer GROUP BY 1` before and after the next snapshot | Pending |
| 7 | Happens daily: 0.5% of customers change region or consent | `marts.monthly_revenue_by_region`: the two revenue columns differ, their totals do not | Pending |
| 8 | `job file-generator '--force@order_items@--date@D@--chaos@{"malformed_rate": 0.05}'`. The 0.05% case is the normal daily file | `rows are bad` in the Spark log, one alert, nothing published | Pending |
| 9 | `--force@customers@--date@D@--chaos@{"add_loyalty_tier": true}`, then `--force@order_items@--date@D@--chaos@{"rename_unit_price": true}` | `extra_attributes` holds the new column. The second file is rejected with an alert that names `order_items` and `unit_price` | Pending |
| 10 | Trigger `process_data` twice at once with the same `from` | The second run waits for the first. Same row counts after each | Pending |
| 11 | `analyst 'SELECT * FROM pii_vault.customers'`, and the same with `marts.daily_sales_by_region`. As support: `curl -X POST` on the `pii-lookup` URL with an identity token | Access denied. One contact, and one new row in `audit.access_log` | Pending |
| 12 | [Delete a customer](../runbook.md#delete-a-customer) | `audit.erasures`: rows found in `erase`, 0 in `verify` | Pending |
