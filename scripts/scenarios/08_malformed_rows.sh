#!/usr/bin/env bash
# Scenario 8: 0.05% bad rows are quarantined; 5% bad rows fail the run and publish nothing.
source "$(dirname "$0")/lib.sh"

DAY="${DAY:-2026-12-20}"
REV=$((10#$(date -u +%m%d%H%M)))
TOTALS="SELECT COUNT(*) line_count, SUM(line_total) total, MAX(updated_at) last_update FROM curated.fact_order_lines WHERE order_date='$DAY'"

say "0.05% malformed rows"
generate "generate,--source,order_items,--date,$DAY,--revision,$REV,--malformed-rate,0.0005"
wait_for_processing
events 30 'jsonPayload.event="rows_processed"' | head -n 3
say "published totals"; bqq "$TOTALS"

say "5% malformed rows"
generate "generate,--source,order_items,--date,$DAY,--revision,$((REV + 1)),--malformed-rate,0.05"
wait_for_processing
say "published totals are unchanged"; bqq "$TOTALS"
events 20 'jsonPayload.event=("quality_failure" OR "task_failed")' | head -n 4
say "rejected files and quarantined rows with reason codes"
bqq "SELECT source, file, run_id FROM ops.file_log WHERE source LIKE 'rejected:%' ORDER BY processed_at DESC LIMIT 3"
gcloud storage cat "gs://$PROJECT-quarantine/order_items/**/*.json" 2>/dev/null | head -n 4 || true
