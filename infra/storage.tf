locals {
  # One bucket per layer so that access and retention can differ per layer.
  buckets = {
    landing      = "Files dropped by the file-generator"
    raw          = "Immutable copy of everything ingested"
    processed    = "Partitioned Parquet written by Spark"
    quarantine   = "Rejected records with reason codes"
    system       = "Spark code, build sources and locks"
    source-state = "State of the simulated source systems"
  }

  # Objects holding raw personal data are deleted after a short period.
  expiry_rules = {
    landing    = { days = 14, prefixes = ["customers/"] }
    raw        = { days = 14, prefixes = ["customers/"] }
    quarantine = { days = 14, prefixes = [] }
  }
}

resource "google_storage_bucket" "layer" {
  for_each = local.buckets

  name     = "${var.project_id}-${each.key}"
  location = var.region

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true # so that `terraform destroy` removes everything

  # No soft delete: a deletion request must really remove the data.
  soft_delete_policy {
    retention_duration_seconds = 0
  }

  dynamic "lifecycle_rule" {
    for_each = contains(keys(local.expiry_rules), each.key) ? [local.expiry_rules[each.key]] : []
    content {
      condition {
        age            = lifecycle_rule.value.days
        matches_prefix = lifecycle_rule.value.prefixes
      }
      action {
        type = "Delete"
      }
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_artifact_registry_repository" "services" {
  repository_id = "services"
  location      = var.region
  format        = "DOCKER"
  description   = "Container images of the platform services"

  depends_on = [google_project_service.apis]
}
