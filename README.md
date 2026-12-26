# resonate

An e-commerce data platform on Google Cloud. It collects orders from an unreliable API and files that arrive late or
change, processes them with Spark, and publishes governed tables in BigQuery. All data is generated.

```mermaid
flowchart LR
  subgraph Sources
    API[orders-api<br>Cloud Run]
    GEN[file-generator<br>Cloud Run job]
  end
  API -->|orders-extractor| RAW[(GCS raw)]
  GEN --> LAND[(GCS landing)] -->|file-ingest| RAW
  RAW --> SPARK[Spark<br>temporary Dataproc cluster]
  SPARK --> PROC[(GCS processed)] --> STG[BigQuery staging]
  SPARK -->|bad rows| QUA[(GCS quarantine)]
  SPARK -->|contact details| VAULT[PII vault]
  STG -->|quality gate| CUR[curated] --> MARTS[marts]
  CUR --> STATUS[status-api]
  VAULT --> PII[pii-lookup] --> AUDIT[audit]
  AIRFLOW[Airflow on one VM] -.runs.-> SPARK
```

## Set up from an empty project

You need Terraform 1.11 or newer, the gcloud CLI, and a project with billing.

```bash
gcloud auth login && gcloud auth application-default login
cp infra/settings.example infra/terraform.tfvars   # fill in, never commit
./deploy.sh                                        # the budget alert is created first
./teardown.sh                                      # deletes everything
```

Airflow then loads 60 days of history by itself. Daily work is described in the [runbook](docs/runbook.md), the demo
scenarios in [docs/evidence](docs/evidence/README.md), the API specs are in `docs/api` and the data contracts in `contracts`.

Tests: `pip install pytest ruff duckdb sqlglot pyspark==3.5.3 pyarrow` and each `services/*/requirements.txt`, then `pytest`. Java 17 is needed for Spark.
The DAG tests need Airflow and are skipped without it.

## What each consumer can rely on

| Consumer | Where | Guarantee |
|---|---|---|
| Operations | `marts.order_status_by_region` | Orders load every 30 minutes, to stay within 1 hour of the source |
| Finance | `marts.finance_daily_sales` | Published by 06:00 UTC, with PROVISIONAL or FINAL for each day |
| Analysts | `curated`, `marts` | Stable customer token, no personal data |
| Marketing | `marts.marketing_audience` | Only customers whose latest consent is Y |
| Support | `pii-lookup` | One customer per call. No audit record, no answer |
| Privacy | `erase_customer` DAG | Every layer is erased, checked again and recorded |

Operations and finance read the same fact table, so they agree at any moment. Operations sees the newest state, which can
still change. Finance knows from the status when a day no longer will.

**Late items:** files are due at 02:00 UTC, with a cut-off at 05:00. A day without its file is published as PROVISIONAL
and rebuilt when the file arrives. A day becomes FINAL after 31 days, because orders can change for 30. A missing FX rate
keeps it PROVISIONAL. A later change reopens it.

## Tables

| Table | Grain | Partition | Cluster | Load pattern |
|---|---|---|---|---|
| `staging.orders` | one row per order | none | none | Replaced by each run |
| `staging.order_lines` | one row per order line | none | none | Replaced by each run |
| `staging.customers` | one row per customer and snapshot | none | none | Replaced by each run |
| `staging.products` | one row per product and catalog | none | none | Replaced by each run |
| `curated.fact_orders` | one row per order | order_date | region_at_order, customer_token | MERGE on order_id. Orders change for 30 days, so appending would create duplicates |
| `curated.fact_order_lines` | one row per order_id and item_id | order_date | product_id | MERGE on order_id and item_id. Corrected files change lines that were already loaded |
| `curated.dim_customer` | one row per customer_token and valid_from | none | customer_token | MERGE on customer_token and valid_from. Too small to benefit from partitions |
| `curated.dim_product` | one row per product_id and valid_from | none | product_id | MERGE on product_id and valid_from. Too small to benefit from partitions |
| `pii_vault.customers_incoming` | one row per customer and snapshot | none | none | Replaced by each run |
| `pii_vault.customers` | one row per customer_id | none | customer_id | MERGE on customer_id. Support looks up one customer at a time |
| `audit.access_log` | one row per lookup | none | none | Appended by pii-lookup. Audit records are never updated by the service |
| `audit.erasures` | one row per request, layer and pass | none | none | Appended by customer-erasure |
| `ops.partition_status` | one row per dataset and partition_date | none | none | MERGE in the same transaction as the data |
| `ops.pipeline_runs` | one row per run_id | none | none | MERGE in the same transaction as the data |
| `ops.dq_results` | one row per run_id and check_name | none | none | Replaced per run_id |
| `marts.daily_sales_by_region` | one row per order_date and region | none | none | Rebuilt after every published run |
| `marts.frequent_customers` | one row per customer_token | none | none | Rebuilt after every published run |
| `marts.daily_revenue_growth` | one row per calendar day | none | none | Rebuilt after every published run |
| `marts.top_products_monthly` | one row per month and product_id | none | none | Rebuilt after every published run |
| `marts.reconciliation_exceptions` | one row per order_id | none | none | Rebuilt after every published run |
| `marts.monthly_revenue_by_region` | one row per month and region | none | none | Rebuilt after every published run |
| `marts.repeat_purchase_rate` | one row per order_date and segment | none | none | Rebuilt after every published run |
| `marts.marketing_audience` | one row per customer_token | view | view | Always current |
| `marts.order_status_by_region` | one row per order_date, region and order_status | view | view | Always current |
| `marts.finance_daily_sales` | one row per order_date and region | view | view | Always current |

Descriptions, owners and classifications for every column are in [sql/tables.yaml](sql/tables.yaml), which also creates the tables.

## Decisions and trade-offs

- **Airflow on one VM, not Composer.** Composer is always on and costs several times more. The VM costs about $50 a month
  and can be stopped. The price is that nobody patches it for us and it is a single point of failure. If it dies, an alert
  reports the silence and missed windows are caught up.
- **Spark on one temporary machine, not serverless.** Serverless Spark starts at 12 vCPUs, more than some trial projects
  allow. One 4 vCPU machine fits, costs about a quarter per hour, and is deleted after every run. It adds about two minutes of start-up.
- **Orders every 30 minutes, not hourly.** With hourly windows the data would be over an hour old just before each publish.
- **Rebuild whole days.** Spark keeps a list of processed batches, finds the order dates a new batch touches, and rebuilds
  only those. A rerun or replay therefore gives the same result.
- **Publish in one transaction.** Data and status change together. A date published by a run that saw newer data is not overwritten.
- **Joins.** Customers, products and FX rates are broadcast, so the orders are not shuffled and the marketplace customer
  (5% of orders) cannot overload one task. `--customer-join salted` spreads that key when customers no longer fit in memory.
- **Partitions and files.** Order date, one file per day. A day is a few MB, far below the ideal 128 MB, and more files would only add overhead.
- **Encryption.** Google-managed keys are used everywhere. Customer-managed keys (CMEK) would be right for the vault bucket
  and dataset if the company has to be able to revoke access. They are not enabled, to save cost and set-up.
- **Access.** One service account per stage, no keys. Analysts read curated and marts, engineers also staging, support only
  `pii-lookup`. Nobody has direct access to the vault.
- **Lineage.** `run_id` and batch columns lead from a fact row back to the raw file. Marts are rebuilt from the facts after each run.

## Assumptions

- The Orders API can return any past window, and an order changes for at most 30 days.
- A deleted customer's orders may stay for finance once nobody can be found through them.
- The source systems honour deletion requests too.

## Known limitations

- An order that changes after its customer was deleted loses its region, because the customer is no longer known.
- Region history older than the oldest raw customer snapshot (30 days) cannot be rebuilt after a tokenization key change.
- The simulator keeps forced order changes and chaos settings in memory. Set `orders_api_min_instances = 1` for a demo.
- The cluster installs three Python packages from PyPI at start. If PyPI is down, the run waits for a retry.
- A budget warns by email. It does not stop spending.

## At 100 times the volume

- Use serverless Spark or an autoscaling cluster, with several 128 MB files per day.
- Shuffle or bucket the customer join instead of broadcasting, with the salted strategy for the marketplace customer.
- Store customer changes instead of a full snapshot per day, and update marts only for changed dates.
- Limit each MERGE to the changed partitions, reserve BigQuery capacity, and move to Composer or Airflow on Kubernetes.
- Read orders from an event stream instead of paging through an API.

## Cost

| | Estimate, us-central1 |
|---|---|
| Airflow VM, always on | $1.80 a day |
| Spark, 48 runs of about 7 minutes | $1.10 a day |
| BigQuery, Cloud Run, storage, builds | under $1 a day |
| **Total while running** | **about $4 a day** |
| Paused ([how](docs/runbook.md#pause-and-resume-to-save-credit)) | cents a day |

Actual spend: not yet measured, it is added after the first deployment.
