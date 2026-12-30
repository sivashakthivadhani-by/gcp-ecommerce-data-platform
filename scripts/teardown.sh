#!/usr/bin/env bash
# Remove everything this platform created, including all data. Irreversible.
# Usage: scripts/teardown.sh --yes-delete-everything
set -euo pipefail

[[ "${1:-}" == "--yes-delete-everything" ]] || { echo "Refusing: pass --yes-delete-everything"; exit 1; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PROJECT_ID="$(sed -n 's/^project_id *= *"\(.*\)".*/\1/p' "$ROOT/infra/terraform.tfvars")"

terraform -chdir="$ROOT/infra" destroy -input=false -auto-approve

echo "==> Buckets created outside Terraform (state, Dataproc staging and temp)"
for bucket in $(gcloud storage ls --project "$PROJECT_ID" | grep -E "tfstate|dataproc-(staging|temp)-"); do
  gcloud storage rm -r "$bucket" || true
done
echo "Done. To be certain nothing bills, also check the console or delete the project."
