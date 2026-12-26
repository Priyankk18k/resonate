locals {
  apis = [
    "artifactregistry", "bigquery", "bigquerydatapolicy", "billingbudgets", "cloudbuild", "cloudresourcemanager",
    "cloudscheduler", "compute", "datacatalog", "datalineage", "dataproc", "iam", "iamcredentials", "iap", "logging",
    "monitoring", "run", "secretmanager", "storage",
  ]
  images         = "${var.region}-docker.pkg.dev/${var.project_id}/resonate"
  sim_start_date = formatdate("YYYY-MM-DD", timeadd("${var.pipeline_start_date}T00:00:00Z", "-${var.history_days * 24}h"))
}

resource "google_project_service" "api" {
  for_each           = toset(local.apis)
  service            = "${each.key}.googleapis.com"
  disable_on_destroy = false
}

# Created before anything that costs money.
resource "google_billing_budget" "monthly" {
  billing_account = var.billing_account
  display_name    = "resonate monthly budget"
  budget_filter {
    projects               = ["projects/${data.google_project.this.number}"]
    credit_types_treatment = "EXCLUDE_ALL_CREDITS" # otherwise the free trial credit would hide all spending
  }
  amount {
    specified_amount {
      units = var.budget_amount
    }
  }
  dynamic "threshold_rules" {
    for_each = [0.25, 0.5, 0.9, 1]
    content {
      threshold_percent = threshold_rules.value
    }
  }
  all_updates_rule {
    monitoring_notification_channels = [google_monitoring_notification_channel.email.id]
  }
}

data "google_project" "this" {
  depends_on = [google_project_service.api]
}

resource "google_artifact_registry_repository" "images" {
  repository_id = "resonate"
  location      = var.region
  format        = "DOCKER"
  depends_on    = [google_project_service.api]
}

resource "google_compute_network" "main" {
  name                    = "resonate"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.api]
}

resource "google_compute_subnetwork" "main" {
  name                     = "resonate"
  network                  = google_compute_network.main.id
  region                   = var.region
  ip_cidr_range            = "10.10.0.0/22"
  private_ip_google_access = true
}

resource "google_compute_firewall" "internal" {
  name          = "resonate-internal"
  network       = google_compute_network.main.id
  source_ranges = [google_compute_subnetwork.main.ip_cidr_range]
  allow {
    protocol = "all" # Spark executors talk to each other on random ports
  }
}

resource "google_compute_firewall" "iap_ssh" {
  name          = "resonate-iap-ssh"
  network       = google_compute_network.main.id
  source_ranges = ["35.235.240.0/20"] # Identity-Aware Proxy. Nothing is open to the internet
  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}
