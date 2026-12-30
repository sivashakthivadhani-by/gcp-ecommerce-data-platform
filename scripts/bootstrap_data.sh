#!/usr/bin/env bash
# First data load after a fresh deployment: 60 days of files and order history.
# Usage: PROJECT=my-project scripts/bootstrap_data.sh
set -euo pipefail

: "${PROJECT:?set PROJECT}"
REGION="${REGION:-us-central1}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

day() { python -c "from datetime import date, timedelta; print(date.today() + timedelta(days=$1))" | tr -d '\r'; }
sunday() { python -c "from datetime import date, timedelta; t = date.today(); print(t - timedelta(days=(t.weekday() + 1) % 7))" | tr -d '\r'; }
generate() { gcloud run jobs execute file-generator --project "$PROJECT" --region "$REGION" --wait --args="$1" >/dev/null; echo "generated $1"; }

# The simulator's data starts on 2026-10-31.
generate "generate,--source,fx_rates,--date,2026-10-31,--end-date,$(day 0)"
generate "generate,--source,products,--date,$(sunday)"
for offset in -29 -15 -1 0; do generate "generate,--source,customers,--date,$(day $offset)"; done
generate "generate,--source,order_items,--date,2026-10-31,--end-date,$(day -1)"
CLOUDSDK_CORE_PROJECT="$PROJECT" bash "$ROOT/scripts/seed_history.sh" 2026-10-31 "$(day -1)" "$REGION"
echo "Done. Airflow ingests the files within 15 minutes and processes everything."
