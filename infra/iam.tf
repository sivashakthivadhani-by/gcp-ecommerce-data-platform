# One service account per service and pipeline stage. No keys are ever created,
# and no runtime identity gets Owner or Editor.
locals {
  service_accounts = {
    orders-api     = "Simulated upstream Orders API"
    file-generator = "Simulated file drops"
    extractor      = "Orders API ingestion"
    spark          = "Spark processing"
    airflow        = "Orchestration VM"
    status-api     = "Data product status service"
    pii-lookup     = "Audited support lookup service"
    scheduler      = "Cloud Scheduler triggers"
    build          = "Cloud Build"
    deletion       = "Customer deletion job"
    analyst        = "Persona: analyst"
    support        = "Persona: customer support"
  }

  bucket_roles = [
    { bucket = "landing", account = "file-generator", role = "roles/storage.objectAdmin" },
    { bucket = "landing", account = "airflow", role = "roles/storage.objectUser" },
    { bucket = "source-state", account = "orders-api", role = "roles/storage.objectUser" },
    { bucket = "source-state", account = "file-generator", role = "roles/storage.objectViewer" },
    { bucket = "raw", account = "extractor", role = "roles/storage.objectUser" },
    { bucket = "raw", account = "airflow", role = "roles/storage.objectUser" },
    { bucket = "raw", account = "spark", role = "roles/storage.objectViewer" },
    { bucket = "processed", account = "spark", role = "roles/storage.objectAdmin" },
    { bucket = "quarantine", account = "spark", role = "roles/storage.objectUser" },
    { bucket = "system", account = "spark", role = "roles/storage.objectUser" },
    { bucket = "system", account = "airflow", role = "roles/storage.objectUser" },
    { bucket = "processed", account = "airflow", role = "roles/storage.objectUser" }, # replay with rebuild
    { bucket = "system", account = "build", role = "roles/storage.objectViewer" },
    { bucket = "landing", account = "deletion", role = "roles/storage.objectUser" },
    { bucket = "raw", account = "deletion", role = "roles/storage.objectUser" },
    { bucket = "processed", account = "deletion", role = "roles/storage.objectUser" },
    { bucket = "quarantine", account = "deletion", role = "roles/storage.objectUser" },
  ]

  dataset_roles = [
    { dataset = "staging", account = "spark", role = "roles/bigquery.dataEditor" },
    { dataset = "curated", account = "spark", role = "roles/bigquery.dataViewer" },
    { dataset = "pii_vault", account = "spark", role = "roles/bigquery.dataEditor" },
    { dataset = "ops", account = "spark", role = "roles/bigquery.dataEditor" },
    { dataset = "staging", account = "airflow", role = "roles/bigquery.dataEditor" },
    { dataset = "curated", account = "airflow", role = "roles/bigquery.dataEditor" },
    { dataset = "marts", account = "airflow", role = "roles/bigquery.dataEditor" },
    { dataset = "pii_vault", account = "airflow", role = "roles/bigquery.dataEditor" },
    { dataset = "ops", account = "airflow", role = "roles/bigquery.dataEditor" },
    { dataset = "ops", account = "status-api", role = "roles/bigquery.dataViewer" },
    { dataset = "marts", account = "analyst", role = "roles/bigquery.dataViewer" },
    { dataset = "curated", account = "analyst", role = "roles/bigquery.dataViewer" },
    { dataset = "pii_vault", account = "pii-lookup", role = "roles/bigquery.dataViewer" },
    { dataset = "pii_vault", account = "deletion", role = "roles/bigquery.dataEditor" },
    { dataset = "curated", account = "deletion", role = "roles/bigquery.dataEditor" },
    { dataset = "marts", account = "deletion", role = "roles/bigquery.dataEditor" },
    { dataset = "staging", account = "deletion", role = "roles/bigquery.dataEditor" },
    { dataset = "ops", account = "deletion", role = "roles/bigquery.dataEditor" },
  ]

  # Roles that only exist at project level.
  project_roles = [
    { account = "spark", role = "roles/dataproc.worker" },
    { account = "spark", role = "roles/bigquery.jobUser" },
    { account = "spark", role = "roles/bigquery.readSessionUser" },
    { account = "airflow", role = "roles/dataproc.editor" },
    { account = "airflow", role = "roles/run.viewer" }, # to follow job executions
    { account = "airflow", role = "roles/bigquery.jobUser" },
    { account = "airflow", role = "roles/logging.logWriter" },
    { account = "airflow", role = "roles/monitoring.metricWriter" },
    { account = "status-api", role = "roles/bigquery.jobUser" },
    { account = "pii-lookup", role = "roles/bigquery.jobUser" },
    { account = "analyst", role = "roles/bigquery.jobUser" },
    { account = "build", role = "roles/logging.logWriter" },
    { account = "deletion", role = "roles/bigquery.jobUser" },
  ]
}

resource "google_service_account" "sa" {
  for_each = local.service_accounts

  account_id   = "sa-${each.key}"
  display_name = each.value

  depends_on = [google_project_service.apis]
}

resource "google_storage_bucket_iam_member" "this" {
  for_each = { for b in local.bucket_roles : "${b.bucket}/${b.account}" => b }

  bucket = google_storage_bucket.layer[each.value.bucket].name
  role   = each.value.role
  member = "serviceAccount:${google_service_account.sa[each.value.account].email}"
}

resource "google_bigquery_dataset_iam_member" "this" {
  for_each = { for d in local.dataset_roles : "${d.dataset}/${d.account}" => d }

  dataset_id = google_bigquery_dataset.layer[each.value.dataset].dataset_id
  role       = each.value.role
  member     = "serviceAccount:${google_service_account.sa[each.value.account].email}"
}

resource "google_project_iam_member" "this" {
  for_each = { for p in local.project_roles : "${p.account}/${p.role}" => p }

  project = var.project_id
  role    = each.value.role
  member  = "serviceAccount:${google_service_account.sa[each.value.account].email}"
}

resource "google_artifact_registry_repository_iam_member" "build" {
  location   = google_artifact_registry_repository.services.location
  repository = google_artifact_registry_repository.services.name
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.sa["build"].email}"
}

# Airflow submits Spark batches that run as the spark identity.
resource "google_service_account_iam_member" "airflow_uses_spark" {
  service_account_id = google_service_account.sa["spark"].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.sa["airflow"].email}"
}

# The operator can act as the two personas to demonstrate what each may and may not do.
resource "google_service_account_iam_member" "personas" {
  for_each = toset(["analyst", "support"])

  service_account_id = google_service_account.sa[each.value].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = var.operator_member
}
