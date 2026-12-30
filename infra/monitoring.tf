# Pipeline events are written from the Airflow VM, so their metrics belong to resource type gce_instance.
locals {
  events = "logName=\"projects/${var.project_id}/logs/pipeline-events\""

  counters = {
    pipeline_events = {
      # Skip the logging library's own diagnostic entries, which carry no event name.
      filter = "${local.events} AND jsonPayload.event:*"
      label  = "event"
      value  = "EXTRACT(jsonPayload.event)"
    }
    orders_api_rejections = {
      filter = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"orders-api\" AND jsonPayload.message=\"request rejected\""
      label  = "status"
      value  = "EXTRACT(jsonPayload.status)"
    }
  }

  distributions = {
    freshness_age_minutes = { event = "freshness", field = "age_minutes" }
    rows_processed        = { event = "rows_processed", field = "good" }
    rows_quarantined      = { event = "rows_processed", field = "quarantined" }
  }

  # Log-based alerts: each e-mail carries the fields needed to act.
  alerts = {
    "failed-run" = {
      display = "Pipeline task failed"
      filter  = "${local.events} AND jsonPayload.event=\"task_failed\""
      labels  = ["dag", "task", "date", "error", "log_url"]
    }
    "freshness-slo" = {
      display = "Freshness SLO breached: orders older than 60 minutes"
      filter  = "${local.events} AND jsonPayload.event=\"freshness\" AND jsonPayload.breach=true"
      labels  = ["dataset", "age_minutes"]
    }
    "data-quality" = {
      display = "Data quality failure, quarantine spike or breaking schema change"
      filter  = "${local.events} AND (jsonPayload.event=\"quality_failure\" OR jsonPayload.event=\"schema_breaking_change\" OR (jsonPayload.event=\"task_failed\" AND jsonPayload.task=\"quality_gate\"))"
      labels  = ["event", "source", "error", "run_id"]
    }
  }
}

resource "google_logging_metric" "counter" {
  for_each = local.counters

  name   = each.key
  filter = each.value.filter
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    labels {
      key = each.value.label
    }
  }
  label_extractors = { (each.value.label) = each.value.value }

  depends_on = [google_project_service.apis]
}

resource "google_logging_metric" "distribution" {
  for_each = local.distributions

  name            = each.key
  filter          = "${local.events} AND jsonPayload.event=\"${each.value.event}\""
  value_extractor = "EXTRACT(jsonPayload.${each.value.field})"
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "DISTRIBUTION"
  }
  bucket_options {
    exponential_buckets {
      num_finite_buckets = 40
      growth_factor      = 2
      scale              = 1
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_alert_policy" "log" {
  for_each = local.alerts

  display_name          = each.value.display
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]

  conditions {
    display_name = each.value.display
    condition_matched_log {
      filter           = each.value.filter
      label_extractors = { for name in each.value.labels : name => "EXTRACT(jsonPayload.${name})" }
    }
  }

  alert_strategy {
    notification_rate_limit {
      period = "300s"
    }
    auto_close = "1800s"
  }

  documentation {
    content = "See docs/runbook.md. Fields of the failing event are attached as labels."
  }
}

# Catches the case where nothing at all is reporting, for example the Airflow VM being down.
resource "google_monitoring_alert_policy" "freshness_silent" {
  display_name          = "No freshness reports for 1 hour"
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]

  conditions {
    display_name = "freshness metric absent"
    condition_absent {
      filter   = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.distribution["freshness_age_minutes"].name}\" AND resource.type=\"gce_instance\""
      duration = "3600s"
      aggregations {
        alignment_period   = "600s"
        per_series_aligner = "ALIGN_DELTA"
      }
    }
  }
}

resource "google_monitoring_dashboard" "platform" {
  dashboard_json = jsonencode({
    displayName = "Data platform"
    mosaicLayout = {
      columns = 12
      tiles = [
        for i, chart in [
          { title = "Pipeline events (runs, failures)", metric = "pipeline_events", resource = "gce_instance", aligner = "ALIGN_SUM", reducer = "REDUCE_SUM", group = ["metric.label.event"] },
          { title = "Freshness of orders (minutes, p99)", metric = "freshness_age_minutes", resource = "gce_instance", aligner = "ALIGN_DELTA", reducer = "REDUCE_PERCENTILE_99", group = [] },
          { title = "Rows processed", metric = "rows_processed", resource = "gce_instance", aligner = "ALIGN_DELTA", reducer = "REDUCE_PERCENTILE_99", group = [] },
          { title = "Rows quarantined", metric = "rows_quarantined", resource = "gce_instance", aligner = "ALIGN_DELTA", reducer = "REDUCE_PERCENTILE_99", group = [] },
          { title = "Orders API errors and 429s", metric = "orders_api_rejections", resource = "cloud_run_revision", aligner = "ALIGN_SUM", reducer = "REDUCE_SUM", group = ["metric.label.status"] },
          ] : merge(
          # The API drops zero positions and empty lists, so omit them to avoid endless drift.
          { for axis, value in { xPos = (i % 2) * 6, yPos = floor(i / 2) * 4 } : axis => value if value != 0 },
          {
            width  = 6
            height = 4
            widget = {
              title = chart.title
              xyChart = {
                dataSets = [{
                  plotType   = "LINE"
                  targetAxis = "Y1"
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"logging.googleapis.com/user/${chart.metric}\" AND resource.type=\"${chart.resource}\""
                      aggregation = merge(
                        {
                          alignmentPeriod    = "300s"
                          perSeriesAligner   = chart.aligner
                          crossSeriesReducer = chart.reducer
                        },
                        { for key, fields in { groupByFields = chart.group } : key => fields if length(fields) > 0 }
                      )
                    }
                  }
                }]
              }
            }
        })
      ]
    }
  })

  depends_on = [google_logging_metric.counter, google_logging_metric.distribution]
}
