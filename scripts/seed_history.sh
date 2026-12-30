#!/usr/bin/env bash
# First-time load of order history: one extractor run per day, two at a time.
# Each run is limited to 2 requests/s, so together they stay under the API limit of 5.
# Safe to rerun: published windows are skipped.
# Usage: scripts/seed_history.sh 2026-10-31 2026-12-29 [region]
set -euo pipefail

FROM="$1"
TO="$2"
REGION="${3:-us-central1}"

days() {
  python -c "
from datetime import date, timedelta
d, end = date.fromisoformat('$FROM'), date.fromisoformat('$TO')
while d <= end:
    print(d, d + timedelta(days=1)); d += timedelta(days=1)
"
}

days | tr -d '\r' | xargs -n 2 -P 2 bash -c '
  if gcloud run jobs execute orders-extractor --region "'"$REGION"'" --wait \
      --update-env-vars "WINDOW_START=$0T00:00:00Z,WINDOW_END=$1T00:00:00Z,RUN_ID=seed-$0,PAGE_SIZE=1000" >/dev/null 2>&1; then
    echo "ok     $0"
  else
    echo "FAILED $0"
  fi'
