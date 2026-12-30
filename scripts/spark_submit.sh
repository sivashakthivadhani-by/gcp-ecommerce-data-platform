#!/usr/bin/env bash
# Submit the Spark job by hand. Airflow submits the same batch definition.
# Usage: PROJECT=my-project RUN_ID=my-run scripts/spark_submit.sh --item-dates 2026-12-01 ...
set -euo pipefail

: "${PROJECT:?set PROJECT}" "${RUN_ID:?set RUN_ID}"
REGION="${REGION:-us-central1}"
SYSTEM="gs://$PROJECT-system"
FILES="$SYSTEM/contracts/orders.yaml,$SYSTEM/contracts/order_items.yaml,$SYSTEM/contracts/customers.yaml,$SYSTEM/contracts/products.yaml,$SYSTEM/contracts/fx_rates.yaml"

gcloud dataproc batches submit pyspark "$SYSTEM/spark/job.py" \
  --project "$PROJECT" --region "$REGION" --batch "$RUN_ID" --version 2.2 \
  --service-account "sa-spark@$PROJECT.iam.gserviceaccount.com" \
  --subnet "data-platform-$REGION" \
  --py-files "$SYSTEM/spark/transforms.py,$SYSTEM/spark/contracts.py" \
  --files "$FILES" \
  --properties spark.driver.cores=4,spark.executor.cores=4,spark.executor.instances=2,spark.dynamicAllocation.enabled=false,spark.dataproc.lineage.enabled=true \
  -- --run-id "$RUN_ID" --project "$PROJECT" \
  --raw-bucket "$PROJECT-raw" --processed-bucket "$PROJECT-processed" \
  --quarantine-bucket "$PROJECT-quarantine" --system-bucket "$PROJECT-system" \
  --token-secret "projects/$PROJECT/secrets/tokenization-key/versions/latest" \
  "$@"
