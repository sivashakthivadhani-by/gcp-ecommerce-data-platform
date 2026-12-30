output "orders_api_url" {
  description = "Base URL of the simulated Orders API."
  value       = google_cloud_run_v2_service.orders_api.uri
}

output "private_service_urls" {
  description = "URLs of the IAM-protected services."
  value       = { for k, s in google_cloud_run_v2_service.private : k => s.uri }
}

output "buckets" {
  description = "Bucket name per data layer."
  value       = { for k, b in google_storage_bucket.layer : k => b.name }
}

output "service_accounts" {
  description = "Email of each service account."
  value       = { for k, s in google_service_account.sa : k => s.email }
}

output "image_repository" {
  description = "Artifact Registry path for service images."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.services.repository_id}"
}
