locals {
  # Days until objects are deleted, per path prefix. "" means the whole bucket.
  buckets = {
    landing    = { "" = 7 }
    raw        = { "raw/customers/" = 30, "raw/orders/" = 180 } # customers hold PII, orders hold customer IDs
    processed  = { "enriched/" = 14 }
    vault      = { "" = 7 } # BigQuery holds the current contact details
    quarantine = { "" = 30 }
  }
}

resource "google_storage_bucket" "data" {
  for_each                    = local.buckets
  name                        = "${var.project_id}-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  soft_delete_policy {
    retention_duration_seconds = 0 # a deletion request must really delete
  }
  dynamic "lifecycle_rule" {
    for_each = each.value
    content {
      action {
        type = "Delete"
      }
      condition {
        age            = lifecycle_rule.value
        matches_prefix = lifecycle_rule.key == "" ? null : [lifecycle_rule.key]
      }
    }
  }
  depends_on = [google_project_service.api]
}
