# Generated values go straight to Secret Manager. Write-only arguments keep them out of the Terraform state.
locals {
  generated_secrets = toset(["orders-api-token", "orders-api-admin-token", "tokenization-key", "airflow-secret"])
}

ephemeral "random_password" "generated" {
  for_each = local.generated_secrets
  length   = 48
  special  = false
}

resource "google_secret_manager_secret" "secret" {
  for_each  = setunion(local.generated_secrets, ["alert-webhook"])
  secret_id = each.key
  replication {
    auto {}
  }
  depends_on = [google_project_service.api]
}

resource "google_secret_manager_secret_version" "generated" {
  for_each               = local.generated_secrets
  secret                 = google_secret_manager_secret.secret[each.key].id
  secret_data_wo         = ephemeral.random_password.generated[each.key].result
  secret_data_wo_version = each.key == "tokenization-key" ? var.tokenization_key_version : 1
}

resource "google_secret_manager_secret_version" "webhook" {
  secret                 = google_secret_manager_secret.secret["alert-webhook"].id
  secret_data_wo         = var.alert_webhook_url
  secret_data_wo_version = 1
}

resource "google_secret_manager_secret_iam_member" "reader" {
  for_each = toset([
    "orders-api-token/orders-api", "orders-api-token/orders-extractor", "orders-api-admin-token/orders-api",
    "tokenization-key/spark-batch", "tokenization-key/customer-erasure", "airflow-secret/airflow", "alert-webhook/airflow",
  ])
  secret_id = google_secret_manager_secret.secret[split("/", each.key)[0]].id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.runtime[split("/", each.key)[1]].member
}
