locals {
  datasets = {
    staging   = "Run-scoped loads from Spark, before quality gates"
    curated   = "Deduplicated, tokenized facts and dimensions"
    marts     = "Analytics-ready tables and views"
    pii_vault = "Restricted: raw customer contact details"
    ops       = "Pipeline runs, data quality results, partition status and audit records"
  }
}

resource "google_bigquery_dataset" "layer" {
  for_each = local.datasets

  dataset_id  = each.key
  location    = var.region
  description = each.value

  # Shortest time travel on the vault, so deleted personal data disappears sooner.
  max_time_travel_hours      = each.key == "pii_vault" ? "48" : "168"
  delete_contents_on_destroy = true

  # Run-scoped staging tables clean themselves up.
  default_table_expiration_ms = each.key == "staging" ? 3 * 24 * 3600 * 1000 : null

  labels = {
    owner          = "data-engineering"
    classification = each.key == "pii_vault" ? "restricted" : "internal"
  }

  depends_on = [google_project_service.apis]
}

# Data Access audit logs: who read which BigQuery data, including the PII vault.
resource "google_project_iam_audit_config" "bigquery" {
  project = var.project_id
  service = "bigquery.googleapis.com"

  audit_log_config {
    log_type = "DATA_READ"
  }
  audit_log_config {
    log_type = "DATA_WRITE"
  }
}
