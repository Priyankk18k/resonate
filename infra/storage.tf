locals {
  # Days until objects are deleted, per path prefix. "" means the whole bucket.
  buckets = {
    landing    = { "" = 7 }
    raw        = { "raw/customers/" = 30, "raw/orders/" = 180 }              # customers hold PII, orders hold customer IDs
    processed  = { "enriched/" = 14, "google-cloud-dataproc-metainfo/" = 7 } # the second is Spark's own scratch space
    vault      = { "" = 7 }                                                  # BigQuery holds the current contact details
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

# Spark code. The folder is named after its content, so a running job never sees a half-updated version.
data "archive_file" "spark" {
  type        = "zip"
  output_path = "${path.module}/.terraform/spark.zip"
  dynamic "source" {
    for_each = toset(concat(["services/__init__.py"], flatten([
      for folder in ["contracts", "spark", "services/common"] :
      [for f in fileset("${path.module}/../${folder}", "*.{py,yaml}") : "${folder}/${f}"]
    ])))
    content {
      filename = source.value
      content  = file("${path.module}/../${source.value}")
    }
  }
}

resource "google_storage_bucket_object" "spark" {
  for_each = { "code.zip" = data.archive_file.spark.output_path, "process.py" = "${path.module}/../spark/process.py" }
  bucket   = google_storage_bucket.data["processed"].name
  name     = "code/${data.archive_file.spark.output_sha256}/${each.key}"
  source   = each.value
}
