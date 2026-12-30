#!/usr/bin/env bash
# Scenario 3: backfill 14 days in parallel; the result must equal what the daily runs produced.
source "$(dirname "$0")/lib.sh"

FROM="${FROM:-2026-12-01}" TO="${TO:-2026-12-14}"
TOTALS="SELECT COUNT(*) orders, COUNT(DISTINCT order_id) unique_orders, SUM(order_total_usd) usd,
  BIT_XOR(FARM_FINGERPRINT(CONCAT(order_id, order_status))) fingerprint
  FROM curated.fact_orders WHERE order_date BETWEEN '$FROM' AND '$TO'"

say "before the backfill"; bqq "$TOTALS"
started="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
say "backfill $FROM to $TO"
airflow_cli "dags trigger backfill_orders --conf '{\"from_date\":\"$FROM\",\"to_date\":\"$TO\"}'" >/dev/null
for _ in $(seq 1 60); do
  sleep 30
  state="$(airflow_cli "dags list-runs backfill_orders -o json" | python -c 'import json,sys; r=json.load(sys.stdin); print(sorted(r, key=lambda x: x["run_after"])[-1]["state"])')"
  [[ "$state" == success || "$state" == failed ]] && break
done
echo "backfill run: $state"
wait_for_processing
say "after the backfill (must be identical)"; bqq "$TOTALS"
say "hard rate limit rejections during the backfill"
gcloud logging read "resource.labels.service_name=orders-api AND jsonPayload.reason=\"hard_limit\" AND timestamp>=\"$started\"" --project "$PROJECT" --limit 100 --format="value(timestamp)" | wc -l
