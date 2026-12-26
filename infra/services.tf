locals {
  bucket = { for name, b in google_storage_bucket.data : name => "gs://${b.name}" }

  simulator = { SIM_START_DATE = local.sim_start_date }
  bigquery  = { PROJECT_ID = var.project_id, BQ_LOCATION = var.region }

  services = {
    orders-api = {
      env     = local.simulator
      secrets = { API_TOKENS = "orders-api-token", ADMIN_TOKEN = "orders-api-admin-token" }
      memory  = "1Gi"
      min     = var.orders_api_min_instances
      max     = 1 # the rate limit is per instance
      # Open at the network level, like a real external API. It checks its own bearer token.
      invokers = ["allUsers"]
    }
    status-api = {
      env      = local.bigquery
      secrets  = {}
      memory   = "512Mi"
      min      = 0
      max      = 2
      invokers = setunion(local.analysts, var.engineer_members)
    }
    pii-lookup = {
      env      = local.bigquery
      secrets  = {}
      memory   = "512Mi"
      min      = 0
      max      = 2
      invokers = var.support_members
    }
  }

  jobs = {
    file-generator = {
      env     = merge(local.simulator, { LANDING_STORE = local.bucket.landing })
      secrets = {}
      memory  = "2Gi"
      timeout = "1800s"
    }
    file-ingest = {
      env     = { LANDING_STORE = local.bucket.landing, RAW_STORE = local.bucket.raw }
      secrets = {}
      memory  = "1Gi"
      timeout = "1800s"
    }
    orders-extractor = {
      env = {
        ORDERS_API_URL = google_cloud_run_v2_service.service["orders-api"].uri
        RAW_STORE      = local.bucket.raw
        PAGE_SIZE      = "1000"
        MAX_RPS        = "1"
      }
      secrets = { ORDERS_API_TOKEN = "orders-api-token" }
      memory  = "512Mi"
      timeout = "2400s"
    }
    customer-erasure = {
      env     = merge(local.bigquery, { for name, uri in local.bucket : "${upper(name)}_STORE" => uri })
      secrets = { TOKEN_KEY = "tokenization-key" }
      memory  = "2Gi"
      timeout = "1800s"
    }
    warehouse = {
      env = merge(local.bigquery, {
        POLICY_TAGS = jsonencode({ for name, tag in google_data_catalog_policy_tag.level : name => tag.name })
      })
      secrets = {}
      memory  = "512Mi"
      timeout = "600s"
    }
  }
}

resource "google_cloud_run_v2_service" "service" {
  for_each            = local.services
  name                = each.key
  location            = var.region
  deletion_protection = false
  template {
    service_account                  = google_service_account.runtime[each.key].email
    timeout                          = "120s"
    max_instance_request_concurrency = 40
    scaling {
      min_instance_count = each.value.min
      max_instance_count = each.value.max
    }
    containers {
      image = "${local.images}/${each.key}:${var.image_tag}"
      resources {
        limits            = { cpu = "1", memory = each.value.memory }
        startup_cpu_boost = true
      }
      dynamic "env" {
        for_each = each.value.env
        content {
          name  = env.key
          value = env.value
        }
      }
      dynamic "env" {
        for_each = each.value.secrets
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = env.value
              version = "latest"
            }
          }
        }
      }
    }
  }
  depends_on = [google_secret_manager_secret_iam_member.reader, google_secret_manager_secret_version.generated]
}

resource "google_cloud_run_v2_service_iam_member" "invoker" {
  for_each = merge([
    for name, s in local.services : { for m in s.invokers : "${name}/${m}" => { service = name, member = m } }
  ]...)
  name     = google_cloud_run_v2_service.service[each.value.service].name
  location = var.region
  role     = "roles/run.invoker"
  member   = each.value.member

  depends_on = [google_service_account.runtime]
}

resource "google_cloud_run_v2_job" "job" {
  for_each            = local.jobs
  name                = each.key
  location            = var.region
  deletion_protection = false
  template {
    template {
      service_account = google_service_account.runtime[each.key].email
      timeout         = each.value.timeout
      max_retries     = 0 # Airflow retries
      containers {
        image = "${local.images}/${each.key}:${var.image_tag}"
        args  = each.key == "warehouse" ? ["init"] : null
        resources {
          limits = { cpu = "1", memory = each.value.memory }
        }
        dynamic "env" {
          for_each = each.value.env
          content {
            name  = env.key
            value = env.value
          }
        }
        dynamic "env" {
          for_each = each.value.secrets
          content {
            name = env.key
            value_source {
              secret_key_ref {
                secret  = env.value
                version = "latest"
              }
            }
          }
        }
      }
    }
  }
  depends_on = [google_secret_manager_secret_iam_member.reader, google_secret_manager_secret_version.generated]
}

resource "google_cloud_run_v2_job_iam_member" "airflow" {
  for_each = toset(["file-generator", "file-ingest", "orders-extractor", "customer-erasure"])
  name     = google_cloud_run_v2_job.job[each.key].name
  location = var.region
  role     = "roles/run.jobsExecutorWithOverrides"
  member   = google_service_account.runtime["airflow"].member
}

resource "google_cloud_run_v2_job_iam_member" "scheduler" {
  name     = google_cloud_run_v2_job.job["file-generator"].name
  location = var.region
  role     = "roles/run.invoker"
  member   = google_service_account.runtime["scheduler"].member
}

# Hourly, because files may be up to 6 hours late. Each run sends only what is due.
resource "google_cloud_scheduler_job" "file_generator" {
  name      = "file-generator"
  region    = var.region
  schedule  = "5 * * * *"
  time_zone = "Etc/UTC"
  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/${google_cloud_run_v2_job.job["file-generator"].id}:run"
    oauth_token {
      service_account_email = google_service_account.runtime["scheduler"].email
    }
  }
}
