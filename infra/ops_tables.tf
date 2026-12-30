# Operational tables. Terraform owns them so that services can rely on them from the start.
locals {
  ops_tables = {
    partition_status = {
      description = "Status of each data product partition. Grain: dataset and date. Load: MERGE."
      columns     = "dataset:STRING partition_date:DATE status:STRING provisional_reason:STRING revision:INTEGER row_count:INTEGER fingerprint:INTEGER dq_result:STRING may_restate_until:DATE last_refreshed_at:TIMESTAMP run_id:STRING"
    }
    pipeline_runs = {
      description = "One row per pipeline run. Grain: run_id. Load: append."
      columns     = "run_id:STRING pipeline:STRING status:STRING details:STRING finished_at:TIMESTAMP"
    }
    dq_results = {
      description = "Quality check results. Grain: run and check. Load: append."
      columns     = "run_id:STRING dataset:STRING check_name:STRING severity:STRING observed:FLOAT threshold:FLOAT passed:BOOLEAN checked_at:TIMESTAMP"
    }
    file_log = {
      description = "Source files processed. Grain: run and file. Load: append."
      columns     = "source:STRING business_date:DATE revision:STRING file:STRING row_count:INTEGER run_id:STRING processed_at:TIMESTAMP"
    }
    pii_audit = {
      description = "Every contact-detail lookup: who, when, which customer. Load: append."
      columns     = "request_id:STRING caller:STRING customer_id:STRING outcome:STRING requested_at:TIMESTAMP"
    }
    deletion_requests = {
      description = "Customers who asked to be deleted; used to suppress later snapshots. Load: append."
      columns     = "customer_id:STRING replacement_token:STRING requested_at:TIMESTAMP"
    }
    deletion_evidence = {
      description = "What each deletion removed, per layer. Load: append."
      columns     = "customer_id:STRING layer:STRING action:STRING affected:INTEGER completed_at:TIMESTAMP run_id:STRING"
    }
  }
}

resource "google_bigquery_table" "ops" {
  for_each = local.ops_tables

  dataset_id          = google_bigquery_dataset.layer["ops"].dataset_id
  table_id            = each.key
  description         = each.value.description
  deletion_protection = false

  labels = {
    owner          = "data-engineering"
    classification = "internal"
  }

  schema = jsonencode([
    for column in split(" ", each.value.columns) : {
      name = split(":", column)[0]
      type = split(":", column)[1]
      mode = "NULLABLE"
    }
  ])
}

# The lookup service may append to the audit log and nothing else in ops.
resource "google_bigquery_table_iam_member" "pii_audit_writer" {
  dataset_id = google_bigquery_dataset.layer["ops"].dataset_id
  table_id   = google_bigquery_table.ops["pii_audit"].table_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sa["pii-lookup"].email}"
}
