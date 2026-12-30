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
SERVICES="orders-api file-generator orders-extractor status-api pii-lookup customer-deletion"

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

# Images need a registry and a build identity first; services need the images.
terraform -chdir="$ROOT/infra" apply -input=false -auto-approve \
  -target=google_project_service.apis \
  -target=google_artifact_registry_repository_iam_member.build \
  -target=google_storage_bucket_iam_member.this \
  -target=google_project_iam_member.this

echo "==> Building service images"
TAG="$(date -u +%Y%m%d%H%M%S)"
for service in $SERVICES; do
  gcloud builds submit "$ROOT/services" --project "$PROJECT_ID" --region "$REGION" \
    --config "$ROOT/services/cloudbuild.yaml" \
    --service-account "projects/$PROJECT_ID/serviceAccounts/sa-build@$PROJECT_ID.iam.gserviceaccount.com" \
    --gcs-source-staging-dir "gs://$PROJECT_ID-system/build-source" \
    --substitutions "_SERVICE=$service,_IMAGE=$REGION-docker.pkg.dev/$PROJECT_ID/services/$service:$TAG"
done
echo "image_tag = \"$TAG\"" >"$ROOT/infra/image.auto.tfvars"

echo "==> Deploying"
terraform -chdir="$ROOT/infra" apply -input=false -auto-approve
