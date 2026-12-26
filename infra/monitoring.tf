resource "google_monitoring_notification_channel" "email" {
  display_name = "resonate alerts"
  type         = "email"
  labels       = { email_address = var.alert_email }
  depends_on   = [google_project_service.api]
}

locals {
  events = "logName=\"projects/${var.project_id}/logs/pipeline\""

  # Alerts that fire on a single log entry. Labels become part of the message.
  log_alerts = {
    "Freshness SLO breached" = {
      filter = "${local.events} AND jsonPayload.event=\"freshness\" AND jsonPayload.minutes_behind>60"
      labels = { dataset = "dataset", minutes_behind = "minutes_behind" }
      help   = "Published data is more than an hour old. Look for failed or stuck process_data and orders runs in Airflow."
    }
    "Pipeline task failed" = {
      filter = "${local.events} AND jsonPayload.event=\"task_failed\" AND jsonPayload.task!=\"gate\""
      labels = { dag = "dag", task = "task", date = "date", error = "error", log_url = "log_url" }
      help   = "A task failed after all retries. Nothing from this run was published unless the task is a mart or finish."
    }
    "Data quality failure or quarantine spike" = {
      filter = "${local.events} AND ((jsonPayload.event=\"task_failed\" AND jsonPayload.task=\"gate\") OR (jsonPayload.event=\"published\" AND jsonPayload.bad_share>0.002))"
      labels = { run_id = "run_id", bad_rows = "bad_rows", error = "error" }
      help   = "Check ops.dq_results for the run, and the quarantine bucket for the reasons."
    }
  }

  # Numbers taken from log entries, for the dashboard.
  metrics = {
    freshness_minutes = { filter = "${local.events} AND jsonPayload.event=\"freshness\"", field = "minutes_behind", label = "dataset" }
    rows_processed    = { filter = "${local.events} AND jsonPayload.event=\"published\"", field = "rows", label = null }
    rows_quarantined  = { filter = "${local.events} AND jsonPayload.event=\"published\"", field = "bad_rows", label = null }
    pipeline_events   = { filter = "${local.events} AND jsonPayload.event!=\"freshness\"", field = null, label = "event" }
    api_errors        = { filter = "resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"orders-extractor\" AND jsonPayload.message=\"retrying\"", field = null, label = "reason" }
  }

  charts = {
    "Pipeline runs and failures"  = { metric = "pipeline_events", resource = "global", aligner = "ALIGN_SUM", reducer = "REDUCE_SUM" }
    "Minutes behind, per dataset" = { metric = "freshness_minutes", resource = "global", aligner = "ALIGN_PERCENTILE_99", reducer = "REDUCE_MAX" }
    "Rows processed"              = { metric = "rows_processed", resource = "global", aligner = "ALIGN_DELTA", reducer = "REDUCE_MEAN" }
    "Rows quarantined"            = { metric = "rows_quarantined", resource = "global", aligner = "ALIGN_DELTA", reducer = "REDUCE_MEAN" }
    "API retries by reason"       = { metric = "api_errors", resource = "cloud_run_job", aligner = "ALIGN_SUM", reducer = "REDUCE_SUM" }
  }
}

resource "google_monitoring_alert_policy" "log" {
  for_each              = local.log_alerts
  display_name          = each.key
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]
  conditions {
    display_name = each.key
    condition_matched_log {
      filter           = each.value.filter
      label_extractors = { for name, field in each.value.labels : name => "EXTRACT(jsonPayload.${field})" }
    }
  }
  alert_strategy {
    auto_close = "3600s"
    notification_rate_limit {
      period = "900s"
    }
  }
  documentation {
    content = each.value.help
  }
}

# If Airflow itself is down there are no events at all, so silence is an alert too.
resource "google_monitoring_alert_policy" "silent" {
  display_name          = "Pipeline has gone silent"
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]
  conditions {
    display_name = "No freshness report for an hour"
    condition_absent {
      filter   = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.metric["freshness_minutes"].name}\" AND resource.type=\"global\""
      duration = "3600s"
      aggregations {
        alignment_period     = "300s"
        per_series_aligner   = "ALIGN_DELTA"
        cross_series_reducer = "REDUCE_COUNT"
      }
    }
  }
  documentation {
    content = "Airflow is not reporting. Check the airflow VM."
  }
}

resource "google_logging_metric" "metric" {
  for_each         = local.metrics
  name             = each.key
  filter           = each.value.filter
  value_extractor  = each.value.field == null ? null : "EXTRACT(jsonPayload.${each.value.field})"
  label_extractors = each.value.label == null ? {} : { (each.value.label) = "EXTRACT(jsonPayload.${each.value.label})" }
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = each.value.field == null ? "INT64" : "DISTRIBUTION"
    dynamic "labels" {
      for_each = each.value.label == null ? [] : [each.value.label]
      content {
        key = labels.value
      }
    }
  }
  depends_on = [google_project_service.api]
}

resource "google_monitoring_dashboard" "pipeline" {
  dashboard_json = jsonencode({
    displayName = "Resonate pipeline"
    gridLayout = {
      columns = 2
      widgets = [for title, c in local.charts : {
        title = title
        xyChart = { dataSets = [{
          plotType = "LINE"
          timeSeriesQuery = { timeSeriesFilter = {
            filter = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.metric[c.metric].name}\" AND resource.type=\"${c.resource}\""
            aggregation = {
              alignmentPeriod    = "900s"
              perSeriesAligner   = c.aligner
              crossSeriesReducer = c.reducer
              groupByFields      = local.metrics[c.metric].label == null ? [] : ["metric.label.${local.metrics[c.metric].label}"]
            }
          } }
        }] }
      }]
    }
  })
}
