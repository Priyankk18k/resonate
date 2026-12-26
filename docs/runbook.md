# Runbook

Commands use these values:

```bash
export PROJECT=my-project REGION=us-central1
airflow() { gcloud compute ssh airflow --project $PROJECT --zone $REGION-a --tunnel-through-iap -- \
  "cd /opt/airflow && sudo docker compose --env-file compose.env exec -T scheduler airflow $*"; }
```

Open the Airflow page with the command that `deploy.sh` prints, then go to http://localhost:8080.

## Replay a date or the whole history from raw

```bash
airflow dags trigger process_data -c "'{\"from\": \"2026-12-01\", \"to\": \"2026-12-01\"}'"
```

`from` and `to` are the dates of the raw data. For the whole history use the simulation start date and today. Customer
snapshots stay in raw for 30 days and orders for 180 days, so an older date cannot be cleaned again from raw.

## Backfill orders from the API

```bash
airflow dags trigger backfill_orders -c "'{\"from\": \"2026-12-01\", \"to\": \"2026-12-14\"}'"
```

Four days run at a time, at one request a second each, so the API limit of 5 is never reached. A day that is already
extracted is skipped. New raw data starts `process_data` by itself.

## Quarantined rows

1. Find the reason. The rows are in `gs://$PROJECT-quarantine/<source>/batch=<batch>/` as Parquet
   with a `reasons` column. The number per batch is in `gs://$PROJECT-processed/state/<source>/<batch>.json`.
2. If the source sends a corrected file, do nothing. It is picked up within the hour.
3. If the contract was too strict, change `contracts/<source>.yaml`, run `./deploy.sh`, and replay the file's date.

## Late or broken files

| What happened | What the platform does | What you do |
|---|---|---|
| Items file missing at 05:00 UTC | Alerts, and publishes the day as PROVISIONAL | Nothing. `late_files` picks it up within the hour |
| Corrected file for an older day | Rebuilds that day | Nothing |
| A required column is missing or renamed | Blocks the file before processing. The alert names the source and column | Ask the source to resend, or change the contract and code |
| Wrong checksum or row count | Same | Ask the source to resend |
| Too many bad rows | The run fails and publishes nothing | Get a corrected file. Until then the batch blocks publishing, see below |
| FX rate missing | Dollar values stay empty and the day cannot become FINAL | Nothing. The day is rebuilt when the rate arrives |

A batch with too many bad rows is tried again on every run. To set it aside, delete only its marker, so that the data
stays for investigation: `gcloud storage rm gs://$PROJECT-raw/raw/<source>/dt=<date>/delivery=<id>/_SUCCESS`. Also move
the file out of `gs://$PROJECT-landing`, or it will be delivered again.

## Delete a customer

The request file keeps the customer ID out of job arguments and logs.

```bash
printf CUST-10 | gcloud storage cp - gs://$PROJECT-vault/erasure-requests/REQ-1
airflow dags trigger erase_customer -c "'{\"request_id\": \"REQ-1\"}'"
```

Evidence, as someone who may read the audit dataset. The request is complete when the last `verify` pass shows 0 everywhere:

```sql
SELECT step, layer, found, checked_at FROM audit.erasures WHERE request_id = 'REQ-1' ORDER BY checked_at, layer
```

What remains, and for how long:

| Where | How long | Who can read it |
|---|---|---|
| BigQuery time travel, vault | 48 hours | Vault accounts |
| BigQuery time travel, other datasets (token only) | 7 days | Readers of the dataset |
| BigQuery fail-safe | 7 more days | Google support only |
| Cloud Storage | Nothing: versions and soft delete are off | |
| `audit.access_log`, past support lookups with the customer ID | Kept as an audit record | Privacy team |
| Token in `erased/` and `audit.erasures` | Kept. It blocks the customer from coming back and proves the deletion | Token only |

The source system must delete the customer too. Until it does, each new file brings the contact details back into landing
(7 days) and raw (30 days). Spark drops them, so they go no further. Run the request again with a new ID once the source
has confirmed.

## Rotate the Orders API token

```bash
openssl rand -hex 24 | tr -d '\n' | gcloud secrets versions add orders-api-token --project $PROJECT --data-file=-
gcloud run services update orders-api --project $PROJECT --region $REGION --update-labels rotated=$(date +%s)
```

Extractions that fail in the seconds between the two commands are retried by Airflow.

## Rotate the tokenization key

Every customer token changes, so this is a planned rebuild. Do it only if the key has leaked. Terraform destroys the old
key, so there is no way back.

1. Pause `orders`, `daily_files`, `weekly_products`, `late_files` and `process_data` in Airflow and let runs finish.
2. Set `tokenization_key_version = 2` in `infra/terraform.tfvars` and run `./deploy.sh`.
3. Delete what was made with the old key: `gcloud storage rm -r gs://$PROJECT-processed/{clean,state,enriched,runs,published} gs://$PROJECT-vault/customers`
4. Empty the tables that hold tokens: `TRUNCATE TABLE` for `curated.fact_orders`, `curated.fact_order_lines`,
   `curated.dim_customer` and `pii_vault.customers`.
5. Unpause and replay the whole history. Region history from before the oldest raw customer snapshot (30 days) is lost.
6. Send all earlier deletion requests again: the block list in `erased/` holds old tokens.

## Alerts

| Alert | First look |
|---|---|
| Freshness SLO breached | Failed or waiting runs of `orders` and `process_data` |
| Pipeline task failed | The log link in the alert |
| Data quality failure or quarantine spike | `SELECT * FROM ops.dq_results WHERE NOT passed ORDER BY checked_at DESC` |
| Pipeline has gone silent | The `airflow` machine: `gcloud compute instances describe airflow --zone $REGION-a` |

## Pause and resume, to save credit

```bash
gcloud scheduler jobs pause file-generator --project $PROJECT --location $REGION
gcloud compute instances stop airflow --project $PROJECT --zone $REGION-a     # stops Airflow, and with it all Spark runs
```

To resume, run `gcloud compute instances start` and `gcloud scheduler jobs resume` with the same options. Missed order
windows are extracted automatically. Files are caught up for 8 days. The "gone silent" alert is expected while paused.

## Tear everything down

`./teardown.sh` deletes all resources and data after you type the project ID. Afterwards check that
`gcloud dataproc clusters list --region $REGION` and `gcloud compute instances list` are empty.
