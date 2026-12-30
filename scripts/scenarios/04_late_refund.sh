#!/usr/bin/env bash
# Scenario 4: an order from 20 days ago is refunded; tables, marts and status follow.
source "$(dirname "$0")/lib.sh"

DAY="${DAY:-$(date -u -d '20 days ago' +%F)}"
ORDER="$(bqv "SELECT order_id FROM curated.fact_orders WHERE order_date='$DAY' AND order_status='completed' AND order_total_usd IS NOT NULL ORDER BY order_total_usd DESC LIMIT 1")"
show() {
  bqq "SELECT order_id, order_status, order_total_usd, updated_at FROM curated.fact_orders WHERE order_date='$DAY' AND order_id='$ORDER'"
  bqq "SELECT SUM(completed_orders) completed_orders, SUM(revenue_usd) revenue_usd FROM marts.daily_region_sales WHERE order_date='$DAY'"
  bqq "SELECT partition_date, status, revision, run_id FROM ops.partition_status WHERE partition_date='$DAY'"
}

say "before: $ORDER, created $DAY"; show
say "refund it at the source"
NOW_MINUS="$(date -u -d '2 minutes ago' +%Y-%m-%dT%H:%M:%SZ)"
curl -sf -m 90 -X POST "$(service_url orders-api)/admin/orders/$ORDER/status" \
  -H "Authorization: Bearer $(secret orders-api-admin-token)" -H "Content-Type: application/json" -d '{"order_status":"refunded"}'
echo
sleep 20
say "extract the current window (the 30-minute schedule would do this by itself)"
extract "WINDOW_START=$NOW_MINUS,WINDOW_END=$(date -u +%Y-%m-%dT%H:%M:%SZ),RUN_ID=drill-refund"
wait_for_processing
say "after"; show
