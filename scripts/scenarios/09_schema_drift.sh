#!/usr/bin/env bash
# Scenario 9: an added column flows through; a renamed column is blocked before processing.
source "$(dirname "$0")/lib.sh"

DAY="${DAY:-$(date -u +%F)}"
say "additive change: loyalty_tier appears in customers"
generate "generate,--source,customers,--date,$DAY,--revision,$((10#$(date -u +%m%d%H%M)))" "DRIFT_LOYALTY_TIER=true"
wait_for_processing
bqq "SELECT loyalty_tier, COUNT(*) customers FROM curated.dim_customer WHERE is_current GROUP BY 1 ORDER BY 1"

say "breaking change: unit_price renamed to price in items"
generate "generate,--source,order_items,--date,2026-12-18,--revision,$((10#$(date -u +%m%d%H%M)))" "DRIFT_PRICE_RENAME=true"
airflow_cli "dags trigger ingest_new_files" >/dev/null || true
sleep 150
events 15 'jsonPayload.event="schema_breaking_change"' | head -n 2
say "the rejected file is marked and never reaches raw"
gcloud storage ls "gs://$PROJECT-landing/order_items/dt=2026-12-18/**/_REJECTED"
