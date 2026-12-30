#!/usr/bin/env bash
# Run one versioned SQL file by hand, filling the same {{ params.* }} placeholders Airflow fills.
# Usage: PROJECT=my-project [SUFFIX=..] [RUN_ID=..] [RUN_DATE=..] scripts/run_sql.sh sql/ddl/curated.sql
set -euo pipefail

: "${PROJECT:?set PROJECT}"
sed -e "s/{{ params.project }}/$PROJECT/g" \
  -e "s/{{ params.suffix }}/${SUFFIX:-manual}/g" \
  -e "s/{{ params.run_id }}/${RUN_ID:-manual}/g" \
  -e "s/{{ params.run_date }}/${RUN_DATE:-$(date -u +%F)}/g" \
  "$1" | bq query --project_id="$PROJECT" --location="${LOCATION:-us-central1}" --use_legacy_sql=false --format=pretty
