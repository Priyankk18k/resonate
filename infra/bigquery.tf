locals {
  datasets = {
    staging   = "Output of the run being published"
    curated   = "Orders, order lines, customer and product history. Tokens only"
    marts     = "Reports and views for finance, operations, analysts and marketing"
    ops       = "Pipeline runs, partition status and data quality results"
    pii_vault = "Contact details. Restricted"
    audit     = "Record of every contact lookup"
  }
}

resource "google_bigquery_dataset" "warehouse" {
  for_each                   = local.datasets
  dataset_id                 = each.key
  description                = each.value
  location                   = var.region
  max_time_travel_hours      = each.key == "pii_vault" ? 48 : 168 # deleted people must be gone within 72 hours
  delete_contents_on_destroy = true
  labels                     = { classification = contains(["pii_vault", "audit"], each.key) ? "pii" : "internal" }
  depends_on                 = [google_project_service.api]
}

resource "google_data_catalog_taxonomy" "privacy" {
  display_name           = "resonate-privacy"
  region                 = var.region
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]
  depends_on             = [google_project_service.api]
}

resource "google_data_catalog_policy_tag" "level" {
  for_each     = { pii = "Personal data", restricted = "New source columns nobody has classified yet" }
  taxonomy     = google_data_catalog_taxonomy.privacy.id
  display_name = each.key
  description  = each.value
}
