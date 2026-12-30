#!/usr/bin/env bash
# Scenario 3: backfill 14 days in parallel; the result must equal what the daily runs produced.
source "$(dirname "$0")/lib.sh"

FROM="${FROM:-2026-12-01}" TO="${TO:-2026-12-14}"
RANGE="order_date BETWEEN '$FROM' AND '$TO'"
TOTALS="SELECT COUNT(*) row_count, COUNT(DISTINCT order_id) unique_orders, SUM(order_total_usd) usd FROM curated.fact_orders WHERE $RANGE"

say "before the backfill (rows are also copied aside for an exact comparison)"
bqq "CREATE OR REPLACE TABLE staging.backfill_before AS SELECT * FROM curated.fact_orders WHERE $RANGE"
bqq "$TOTALS"
started="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
say "backfill $FROM to $TO, forcing every window to be fetched again"
airflow_cli "dags trigger backfill_orders --conf '{\"from_date\":\"$FROM\",\"to_date\":\"$TO\"}'" >/dev/null
sleep 30
for _ in $(seq 1 60); do
  sleep 30
  state="$(run_state backfill_orders)"
  [[ "$state" == success || "$state" == failed ]] && break
done
echo "backfill run: $state"
wait_for_processing
say "after the backfill"; bqq "$TOTALS"
say "row by row: nothing lost, added or altered (orders that changed at the source meanwhile are counted apart)"
bqq "SELECT COUNTIF(a.order_id IS NULL) lost, COUNTIF(b.order_id IS NULL) added,
  COUNTIF(a.updated_at = b.updated_at AND (a.order_status != b.order_status OR IFNULL(a.order_total_usd, -1) != IFNULL(b.order_total_usd, -1))) altered,
  COUNTIF(a.updated_at > b.updated_at) changed_at_source
  FROM staging.backfill_before b FULL OUTER JOIN (SELECT * FROM curated.fact_orders WHERE $RANGE) a USING (order_id)"
say "hard rate limit rejections during the backfill"
gcloud logging read "resource.labels.service_name=orders-api AND jsonPayload.reason=\"hard_limit\" AND timestamp>=\"$started\"" --project "$PROJECT" --limit 100 --format="value(timestamp)" | wc -l
