#!/usr/bin/env bash
# Scenario 5: the items file of day D arrives late, and a corrected file for D-4 is resent.
source "$(dirname "$0")/lib.sh"

DAY="${DAY:-2026-12-29}"
EARLIER="$(date -u -d "$DAY - 4 days" +%F)"
show() {
  bqq "SELECT partition_date, status, provisional_reason, revision FROM ops.partition_status WHERE partition_date IN ('$DAY','$EARLIER') ORDER BY 1"
  bqq "SELECT order_date, reconciliation_status, COUNT(*) orders FROM curated.reconciliation WHERE order_date IN ('$DAY','$EARLIER') GROUP BY 1,2 ORDER BY 1,2"
}

# Stage the situation: take the file away (and stop the scheduler redelivering it), then rebuild the day.
gcloud scheduler jobs pause file-generator-hourly --location "$REGION" --project "$PROJECT" >/dev/null
trap 'gcloud scheduler jobs resume file-generator-hourly --location "$REGION" --project "$PROJECT" >/dev/null' EXIT
gcloud storage rm -r "gs://$PROJECT-landing/order_items/dt=$DAY" "gs://$PROJECT-raw/order_items/dt=$DAY" >/dev/null 2>&1 || true
airflow_cli "dags trigger replay --conf '{\"from_date\":\"$DAY\",\"to_date\":\"$DAY\",\"rebuild\":true}'" >/dev/null
for _ in $(seq 1 30); do
  sleep 20
  replay="$(run_state replay)"
  [[ "$replay" == success || "$replay" == failed ]] && break
done
echo "replay run: $replay"
wait_for_processing
say "before: $DAY has no items file"; show

say "the late file for $DAY arrives, and a corrected file for $EARLIER"
generate "generate,--source,order_items,--date,$DAY"
generate "generate,--source,order_items,--date,$EARLIER,--revision,$(date -u +%m%d%H%M)"
wait_for_processing
say "after"; show
