# Airflow on one VM. Compared with the smallest Cloud Composer environment this costs a
# fraction, at the price of managing upgrades and availability ourselves.
variable "airflow_machine_type" {
  description = "Machine type of the Airflow VM."
  type        = string
  default     = "e2-standard-4"
}

resource "google_compute_instance" "airflow" {
  name                      = "airflow"
  zone                      = "${var.region}-a"
  machine_type              = var.airflow_machine_type
  tags                      = ["iap-ssh"]
  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = "projects/ubuntu-os-cloud/global/images/family/ubuntu-2404-lts-amd64"
      size  = 50
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.platform.id
    # Outbound access for image pulls. No inbound rule exists except SSH through IAP.
    access_config {}
  }

  service_account {
    email  = google_service_account.sa["airflow"].email
    scopes = ["cloud-platform"] # what it may do is decided by IAM
  }

  shielded_instance_config {
    enable_secure_boot = true
  }

  metadata = {
    enable-oslogin = "TRUE"
  }

  metadata_startup_script = templatefile("${path.module}/airflow/startup.sh.tftpl", {
    project_id    = var.project_id
    region        = var.region
    system_bucket = google_storage_bucket.layer["system"].name
  })

  depends_on = [google_storage_bucket_object.code, google_storage_bucket_iam_member.this]
}
