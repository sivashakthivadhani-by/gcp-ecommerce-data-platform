#!/usr/bin/env bash
# Replay corrected rows: publish them as a new revision in the landing zone. The pipeline
# picks them up by itself and merges them by key, so only the corrected rows are needed.
# Usage: PROJECT=my-project scripts/resend_rows.sh order_items 2026-12-20 fixed.csv
set -euo pipefail

: "${PROJECT:?set PROJECT}"
SOURCE="$1" DAY="$2" FILE="$3"
FOLDER="$SOURCE/dt=$DAY/rev=$(date -u +%y%m%d%H%M)"
NAME="$FOLDER/$SOURCE.csv"
ROWS=$(($(grep -c '' "$FILE") - 1))
SHA="$(sha256sum "$FILE" | cut -d' ' -f1)"

gcloud storage cp "$FILE" "gs://$PROJECT-landing/$NAME"
printf '{"file":"%s","row_count":%d,"sha256":"%s"}' "$NAME" "$ROWS" "$SHA" |
  gcloud storage cp - "gs://$PROJECT-landing/$FOLDER/_SUCCESS"
echo "published $ROWS rows as $NAME"
