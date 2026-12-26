# One service account per service and stage. No keys, and no owner or editor roles.
locals {
  accounts = merge({
    orders-api       = "Simulated orders API"
    file-generator   = "Simulated file drops"
    file-ingest      = "Checks files and copies them to raw"
    orders-extractor = "Extracts orders to raw"
    status-api       = "Dataset status API"
    pii-lookup       = "Audited contact lookup"
    airflow          = "Orchestration and warehouse loads"
    spark-batch      = "Dataproc batches"
    vault-loader     = "Loads the PII vault"
    warehouse        = "Creates warehouse tables"
    customer-erasure = "Deletes customers on request"
    scheduler        = "Starts the file generator"
    builder          = "Builds images"
  }, var.test_analyst_operator == null ? {} : { test-analyst = "Analyst for demos" })
  test_analyst = "serviceAccount:test-analyst@${var.project_id}.iam.gserviceaccount.com"
  analysts     = setunion(var.analyst_members, var.test_analyst_operator == null ? [] : [local.test_analyst])

  project_roles = [
    "airflow/dataproc.editor", "airflow/run.viewer", "airflow/bigquery.jobUser", "airflow/logging.logWriter",
    "airflow/artifactregistry.reader", "spark-batch/dataproc.worker", "spark-batch/artifactregistry.reader",
    "vault-loader/bigquery.jobUser", "warehouse/bigquery.jobUser", "warehouse/datacatalog.viewer",
    "status-api/bigquery.jobUser", "pii-lookup/bigquery.jobUser", "builder/artifactregistry.writer",
    "customer-erasure/bigquery.jobUser", "builder/logging.logWriter", "builder/storage.objectViewer",
  ]

  bucket_roles = [
    "landing/file-generator/objectUser", "landing/file-ingest/objectViewer", "raw/file-ingest/objectUser",
    "raw/orders-extractor/objectUser", "raw/spark-batch/objectViewer", "processed/spark-batch/objectUser",
    "processed/airflow/objectUser", "vault/spark-batch/objectUser", "vault/vault-loader/objectViewer",
    "quarantine/spark-batch/objectUser", "landing/customer-erasure/objectUser", "raw/customer-erasure/objectUser",
    "processed/customer-erasure/objectUser", "vault/customer-erasure/objectUser",
    "quarantine/customer-erasure/objectUser",
  ]

  dataset_roles = [
    "staging/airflow/dataEditor", "curated/airflow/dataEditor", "marts/airflow/dataEditor", "ops/airflow/dataEditor",
    "pii_vault/vault-loader/dataEditor", "pii_vault/pii-lookup/dataViewer", "audit/pii-lookup/dataEditor",
    "ops/status-api/dataViewer", "staging/customer-erasure/dataEditor", "curated/customer-erasure/dataEditor",
    "marts/customer-erasure/dataEditor", "pii_vault/customer-erasure/dataEditor", "audit/customer-erasure/dataEditor",
  ]

  # People. Nobody gets the vault: support staff go through pii-lookup, which audits every call.
  persona_datasets = merge(
    { for x in setproduct(local.analysts, ["curated", "marts", "ops"]) : "analyst/${x[0]}/${x[1]}" => x },
    { for x in setproduct(var.engineer_members, ["staging", "curated", "marts", "ops"]) : "engineer/${x[0]}/${x[1]}" => x },
  )
}

resource "google_service_account" "runtime" {
  for_each     = local.accounts
  account_id   = each.key
  display_name = each.value
  depends_on   = [google_project_service.api]
}

resource "google_project_iam_member" "runtime" {
  for_each = toset(local.project_roles)
  project  = var.project_id
  role     = "roles/${split("/", each.key)[1]}"
  member   = google_service_account.runtime[split("/", each.key)[0]].member
}

resource "google_storage_bucket_iam_member" "runtime" {
  for_each = toset(local.bucket_roles)
  bucket   = google_storage_bucket.data[split("/", each.key)[0]].name
  role     = "roles/storage.${split("/", each.key)[2]}"
  member   = google_service_account.runtime[split("/", each.key)[1]].member
}

# Airflow has to see which files exist, but it can open only the markers, never the data.
resource "google_storage_bucket_iam_member" "airflow_markers" {
  for_each = toset(["landing", "raw"])
  bucket   = google_storage_bucket.data[each.key].name
  role     = "roles/storage.objectViewer"
  member   = google_service_account.runtime["airflow"].member
  condition {
    title      = "markers_only"
    expression = "resource.type == 'storage.googleapis.com/Bucket' || resource.name.endsWith('/_SUCCESS')"
  }
}

resource "google_bigquery_dataset_iam_member" "runtime" {
  for_each   = toset(local.dataset_roles)
  dataset_id = google_bigquery_dataset.warehouse[split("/", each.key)[0]].dataset_id
  role       = "roles/bigquery.${split("/", each.key)[2]}"
  member     = google_service_account.runtime[split("/", each.key)[1]].member
}

resource "google_bigquery_dataset_iam_member" "table_creator" {
  for_each   = google_bigquery_dataset.warehouse
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataOwner"
  member     = google_service_account.runtime["warehouse"].member
}

resource "google_bigquery_dataset_iam_member" "persona" {
  for_each   = local.persona_datasets
  dataset_id = google_bigquery_dataset.warehouse[each.value[1]].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = each.value[0]
  depends_on = [google_service_account.runtime]
}

resource "google_project_iam_member" "persona_queries" {
  for_each = setunion(local.analysts, var.engineer_members)
  project  = var.project_id
  role     = "roles/bigquery.jobUser"
  member   = each.key

  depends_on = [google_service_account.runtime]
}

# Lets one person act as the test analyst, to show what an analyst can and cannot see. No key is created.
resource "google_service_account_iam_member" "test_analyst_operator" {
  count              = var.test_analyst_operator == null ? 0 : 1
  service_account_id = google_service_account.runtime["test-analyst"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = var.test_analyst_operator
}

resource "google_data_catalog_policy_tag_iam_member" "reader" {
  for_each = toset([
    "pii/vault-loader", "pii/pii-lookup", "pii/customer-erasure", "restricted/airflow", "restricted/customer-erasure",
  ])
  policy_tag = google_data_catalog_policy_tag.level[split("/", each.key)[0]].name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = google_service_account.runtime[split("/", each.key)[1]].member
}

resource "google_service_account_iam_member" "airflow_runs_spark" {
  service_account_id = google_service_account.runtime["spark-batch"].name
  role               = "roles/iam.serviceAccountUser"
  member             = google_service_account.runtime["airflow"].member
}

resource "google_service_account_iam_member" "airflow_loads_vault" {
  service_account_id = google_service_account.runtime["vault-loader"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = google_service_account.runtime["airflow"].member
}

# BigQuery always records data access. Cloud Storage does so only when asked, and the vault bucket needs it.
resource "google_project_iam_audit_config" "storage" {
  project = var.project_id
  service = "storage.googleapis.com"
  dynamic "audit_log_config" {
    for_each = ["DATA_READ", "DATA_WRITE"]
    content {
      log_type = audit_log_config.value
    }
  }
}
