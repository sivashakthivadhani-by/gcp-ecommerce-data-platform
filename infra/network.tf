resource "google_compute_network" "platform" {
  name                    = "data-platform"
  auto_create_subnetworks = false

  depends_on = [google_project_service.apis]
}

resource "google_compute_subnetwork" "platform" {
  name          = "data-platform-${var.region}"
  region        = var.region
  network       = google_compute_network.platform.id
  ip_cidr_range = "10.10.0.0/20"

  # Dataproc Serverless workers have no public IP and reach Google APIs this way.
  private_ip_google_access = true
}

# Spark driver and executors must be able to talk to each other.
resource "google_compute_firewall" "internal" {
  name      = "data-platform-internal"
  network   = google_compute_network.platform.id
  direction = "INGRESS"

  source_ranges = [google_compute_subnetwork.platform.ip_cidr_range]

  allow {
    protocol = "tcp"
  }
  allow {
    protocol = "udp"
  }
  allow {
    protocol = "icmp"
  }
}

# SSH only through Identity-Aware Proxy. Nothing is open to the internet.
resource "google_compute_firewall" "iap_ssh" {
  name      = "data-platform-iap-ssh"
  network   = google_compute_network.platform.id
  direction = "INGRESS"

  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["iap-ssh"]

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}
