locals {
  image_repository = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.services.repository_id}"
}

# --- orders-api: public URL, protected by its own bearer token like a real upstream --------

resource "google_cloud_run_v2_service" "orders_api" {
  name                = "orders-api"
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false

  template {
    service_account                  = google_service_account.sa["orders-api"].email
    timeout                          = "60s"
    max_instance_request_concurrency = 40

    # One instance, so the per-token rate limit is exact.
    scaling {
      min_instance_count = 0
      max_instance_count = 1
    }

    containers {
      image = "${local.image_repository}/orders-api:${var.image_tag}"

      resources {
        limits            = { cpu = "1", memory = "2Gi" }
        startup_cpu_boost = true
      }

      env {
        name  = "SOURCE_STATE_BUCKET"
        value = google_storage_bucket.layer["source-state"].name
      }
      dynamic "env" {
        for_each = {
          ORDERS_API_TOKEN       = "orders-api-token"
          ORDERS_API_ADMIN_TOKEN = "orders-api-admin-token"
        }
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.this[env.value].secret_id
              version = "latest"
            }
          }
        }
      }

      startup_probe {
        http_get {
          path = "/health"
        }
        period_seconds    = 5
        failure_threshold = 24
      }
    }
  }

  depends_on = [google_secret_manager_secret_version.this, google_secret_manager_secret_iam_member.reader]
}

resource "google_cloud_run_v2_service_iam_member" "orders_api_public" {
  name     = google_cloud_run_v2_service.orders_api.name
  location = var.region
  role     = "roles/run.invoker"
  member   = "allUsers"
}

# --- file-generator: job triggered every hour -------------------------------------------

resource "google_cloud_run_v2_job" "file_generator" {
  name                = "file-generator"
  location            = var.region
  deletion_protection = false

  template {
    template {
      service_account = google_service_account.sa["file-generator"].email
      timeout         = "900s"
      max_retries     = 1

      containers {
        image = "${local.image_repository}/file-generator:${var.image_tag}"

        resources {
          limits = { cpu = "1", memory = "2Gi" }
        }

        env {
          name  = "LANDING_URI"
          value = "gs://${google_storage_bucket.layer["landing"].name}"
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_cloud_run_v2_job_iam_member" "scheduler_runs_generator" {
  name     = google_cloud_run_v2_job.file_generator.name
  location = var.region
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.sa["scheduler"].email}"
}

resource "google_cloud_scheduler_job" "file_generator" {
  name        = "file-generator-hourly"
  region      = var.region
  description = "Writes whichever source files are due"
  schedule    = "5 * * * *"
  time_zone   = "Etc/UTC"
  paused      = var.schedules_paused

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${google_cloud_run_v2_job.file_generator.name}:run"

    oauth_token {
      service_account_email = google_service_account.sa["scheduler"].email
    }
  }

  depends_on = [google_project_service.apis]
}

# --- orders-extractor: job started by Airflow with the window in environment overrides ----

resource "google_cloud_run_v2_job" "orders_extractor" {
  name                = "orders-extractor"
  location            = var.region
  deletion_protection = false

  template {
    template {
      service_account = google_service_account.sa["extractor"].email
      timeout         = "1800s"
      max_retries     = 0 # Airflow owns retries

      containers {
        image = "${local.image_repository}/orders-extractor:${var.image_tag}"

        resources {
          limits = { cpu = "1", memory = "512Mi" }
        }

        env {
          name  = "ORDERS_API_URL"
          value = google_cloud_run_v2_service.orders_api.uri
        }
        env {
          name  = "RAW_URI"
          value = "gs://${google_storage_bucket.layer["raw"].name}"
        }
        env {
          name = "ORDERS_API_TOKEN"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.this["orders-api-token"].secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }

  depends_on = [google_secret_manager_secret_version.this, google_secret_manager_secret_iam_member.reader]
}

resource "google_cloud_run_v2_job_iam_member" "airflow_runs_extractor" {
  name     = google_cloud_run_v2_job.orders_extractor.name
  location = var.region
  role     = "roles/run.developer" # includes running with overrides
  member   = "serviceAccount:${google_service_account.sa["airflow"].email}"
}

# --- status-api and pii-lookup: private services, callers authenticate with IAM -----------

resource "google_cloud_run_v2_service" "private" {
  for_each = {
    status-api = {}
    pii-lookup = { ALLOWED_CALLERS = google_service_account.sa["support"].email }
  }

  name                = each.key
  location            = var.region
  deletion_protection = false

  template {
    service_account = google_service_account.sa[each.key].email

    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }

    containers {
      image = "${local.image_repository}/${each.key}:${var.image_tag}"

      dynamic "env" {
        for_each = merge({ GCP_PROJECT = var.project_id, GCP_REGION = var.region }, each.value)
        content {
          name  = env.key
          value = env.value
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}

# Who may call what. pii-lookup: support only, never analysts or pipeline accounts.
resource "google_cloud_run_v2_service_iam_member" "private" {
  for_each = {
    "pii-lookup/support"  = { service = "pii-lookup", member = "serviceAccount:${google_service_account.sa["support"].email}" }
    "status-api/analyst"  = { service = "status-api", member = "serviceAccount:${google_service_account.sa["analyst"].email}" }
    "status-api/operator" = { service = "status-api", member = var.operator_member }
  }

  name     = google_cloud_run_v2_service.private[each.value.service].name
  location = var.region
  role     = "roles/run.invoker"
  member   = each.value.member
}

# --- customer-deletion: run on request -----------------------------------------------------

resource "google_cloud_run_v2_job" "customer_deletion" {
  name                = "customer-deletion"
  location            = var.region
  deletion_protection = false

  template {
    template {
      service_account = google_service_account.sa["deletion"].email
      timeout         = "3600s"
      max_retries     = 1

      containers {
        image = "${local.image_repository}/customer-deletion:${var.image_tag}"

        resources {
          limits = { cpu = "2", memory = "4Gi" }
        }

        env {
          name  = "GCP_PROJECT"
          value = var.project_id
        }
        env {
          name  = "GCP_REGION"
          value = var.region
        }
        env {
          name = "TOKENIZATION_KEY"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.this["tokenization-key"].secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }

  depends_on = [google_secret_manager_secret_version.this, google_secret_manager_secret_iam_member.reader]
}
