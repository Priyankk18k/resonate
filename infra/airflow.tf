locals {
  airflow_env = {
    PROJECT_ID            = var.project_id
    REGION                = var.region
    BQ_LOCATION           = var.region
    PIPELINE_START_DATE   = var.pipeline_start_date
    SIM_START_DATE        = local.sim_start_date
    ORDERS_EVERY_MINUTES  = var.orders_every_minutes
    FINAL_AFTER_DAYS      = var.final_after_days
    LANDING_BUCKET        = google_storage_bucket.data["landing"].name
    RAW_BUCKET            = google_storage_bucket.data["raw"].name
    PROCESSED_BUCKET      = google_storage_bucket.data["processed"].name
    VAULT_BUCKET          = google_storage_bucket.data["vault"].name
    QUARANTINE_BUCKET     = google_storage_bucket.data["quarantine"].name
    SPARK_CODE            = "gs://${google_storage_bucket.data["processed"].name}/code/${data.archive_file.spark.output_sha256}"
    SPARK_MACHINE         = var.spark_machine
    SPARK_SERVICE_ACCOUNT = google_service_account.runtime["spark-batch"].email
    VAULT_SERVICE_ACCOUNT = google_service_account.runtime["vault-loader"].email
    TOKEN_KEY_SECRET      = google_secret_manager_secret_version.generated["tokenization-key"].name
    SUBNET                = google_compute_subnetwork.main.id

    AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT             = jsonencode({ conn_type = "google_cloud_platform" })
    AIRFLOW__CORE__EXECUTOR                       = "LocalExecutor"
    AIRFLOW__CORE__PARALLELISM                    = 12
    AIRFLOW__CORE__LOAD_EXAMPLES                  = "False"
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION    = "False"
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL       = "http://api:8080/execution/"
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS = "True" # reachable only through an IAP tunnel, which checks identity
  }
}

resource "google_compute_instance" "airflow" {
  name                      = "airflow"
  zone                      = "${var.region}-a"
  machine_type              = "e2-standard-2"
  allow_stopping_for_update = true
  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = 30
    }
  }
  network_interface {
    subnetwork = google_compute_subnetwork.main.id
    access_config {} # outbound only, cheaper than Cloud NAT. The firewall blocks all inbound traffic except IAP
  }
  service_account {
    email  = google_service_account.runtime["airflow"].email
    scopes = ["cloud-platform"]
  }
  shielded_instance_config {
    enable_secure_boot = true
  }
  metadata = {
    enable-oslogin = "TRUE"
    airflow-image  = "${local.images}/airflow:${var.image_tag}"
    airflow-env    = join("\n", [for k, v in local.airflow_env : "${k}=${v}"])
    compose        = file("${path.module}/../airflow/compose.yaml")
    startup-script = file("${path.module}/startup.sh")
  }
  depends_on = [
    google_project_iam_member.runtime, google_secret_manager_secret_iam_member.reader,
    google_secret_manager_secret_version.webhook, google_cloud_run_v2_job.job, google_storage_bucket_object.spark,
  ]
}
