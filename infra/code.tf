# Pipeline code and contracts are published to the system bucket, where Spark and Airflow read them.
locals {
  published = merge(
    { for f in fileset("${path.module}/../spark", "*.py") : "spark/${f}" => "${path.module}/../spark/${f}" },
    { for f in fileset("${path.module}/../contracts", "*.yaml") : "contracts/${f}" => "${path.module}/../contracts/${f}" },
    { for f in fileset("${path.module}/../sql", "**/*.sql") : "airflow/sql/${f}" => "${path.module}/../sql/${f}" },
    { for f in fileset("${path.module}/../dags", "**/*.{py,yaml,yml,txt}") : "airflow/dags/${f}" => "${path.module}/../dags/${f}" },
    { for f in fileset("${path.module}/../contracts", "*.yaml") : "airflow/contracts/${f}" => "${path.module}/../contracts/${f}" },
    {
      "airflow/dags/contracts.py"   = "${path.module}/../spark/contracts.py" # one implementation for Spark and Airflow
      "airflow/docker-compose.yaml" = "${path.module}/airflow/docker-compose.yaml"
    },
  )
}

resource "google_storage_bucket_object" "code" {
  for_each = local.published

  bucket = google_storage_bucket.layer["system"].name
  name   = each.key
  source = each.value
}
