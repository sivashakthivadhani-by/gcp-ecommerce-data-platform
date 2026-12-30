# Column-level security: reading a tagged column needs the Fine-Grained Reader role,
# on top of access to the dataset. Analysts get neither.
resource "google_data_catalog_taxonomy" "pii" {
  region                 = var.region
  display_name           = "data-platform-pii"
  description            = "Classification of personal data"
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]

  depends_on = [google_project_service.apis]
}

resource "google_data_catalog_policy_tag" "pii" {
  taxonomy     = google_data_catalog_taxonomy.pii.id
  display_name = "pii"
  description  = "Direct identifiers: name, email, phone, address"
}

resource "google_data_catalog_policy_tag_iam_member" "reader" {
  for_each = toset(["spark", "airflow", "pii-lookup", "deletion"])

  policy_tag = google_data_catalog_policy_tag.pii.name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = "serviceAccount:${google_service_account.sa[each.value].email}"
}

resource "google_bigquery_table" "vault_customer" {
  dataset_id          = google_bigquery_dataset.layer["pii_vault"].dataset_id
  table_id            = "customer"
  description         = "Contact details, one row per customer. Grain: customer_id. Loaded by MERGE."
  deletion_protection = false

  clustering = ["customer_id"]

  labels = {
    owner          = "data-engineering"
    classification = "restricted"
  }

  schema = jsonencode(concat(
    [
      { name = "customer_id", type = "STRING", mode = "REQUIRED", description = "Source customer identifier" },
      { name = "customer_token", type = "STRING", mode = "REQUIRED", description = "Keyed HMAC token used outside the vault" },
    ],
    [for column in ["name", "email", "phone", "address"] : {
      name        = column
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Customer ${column}"
      policyTags  = { names = [google_data_catalog_policy_tag.pii.name] }
    }],
    [
      { name = "updated_at", type = "TIMESTAMP", mode = "NULLABLE", description = "Source update time" },
    ],
  ))
}
