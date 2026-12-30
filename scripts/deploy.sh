#!/usr/bin/env bash
# Deploys the platform into an existing, billing-enabled project.
# Usage: scripts/deploy.sh          (reads infra/terraform.tfvars)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TFVARS="$ROOT/infra/terraform.tfvars"

[[ -f "$TFVARS" ]] || { echo "Missing $TFVARS (copy terraform.tfvars.example)"; exit 1; }

PROJECT_ID="$(sed -n 's/^project_id *= *"\(.*\)".*/\1/p' "$TFVARS")"
REGION="$(sed -n 's/^region *= *"\(.*\)".*/\1/p' "$TFVARS")"
REGION="${REGION:-us-central1}"
STATE_BUCKET="${PROJECT_ID}-tfstate"

echo "==> Enabling the APIs Terraform itself depends on"
gcloud services enable --project "$PROJECT_ID" \
  serviceusage.googleapis.com cloudresourcemanager.googleapis.com \
  cloudbilling.googleapis.com billingbudgets.googleapis.com \
  iam.googleapis.com storage.googleapis.com

echo "==> Ensuring the Terraform state bucket exists"
if ! gcloud storage buckets describe "gs://$STATE_BUCKET" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://$STATE_BUCKET" --project "$PROJECT_ID" \
    --location "$REGION" --uniform-bucket-level-access --public-access-prevention
  gcloud storage buckets update "gs://$STATE_BUCKET" --versioning
fi

echo "==> Applying infrastructure"
terraform -chdir="$ROOT/infra" init -input=false -backend-config="bucket=$STATE_BUCKET"
terraform -chdir="$ROOT/infra" apply -input=false -auto-approve
