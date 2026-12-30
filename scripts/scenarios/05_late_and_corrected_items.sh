#!/usr/bin/env bash
# Scenario 5: the items file of day D arrives late, and a corrected file for D-4 is resent.
source "$(dirname "$0")/lib.sh"

DAY="${DAY:-2026-12-29}"
EARLIER="$(date -u -d "$DAY - 4 days" +%F)"
show() {
  bqq "SELECT partition_date, status, provisional_reason, revision FROM ops.partition_status WHERE partition_date IN ('$DAY','$EARLIER') ORDER BY 1"
  bqq "SELECT order_date, reconciliation_status, COUNT(*) orders FROM curated.reconciliation WHERE order_date IN ('$DAY','$EARLIER') GROUP BY 1,2 ORDER BY 1,2"
}

say "before: $DAY has no items file"; show
say "the late file for $DAY arrives, and a corrected file for $EARLIER"
generate "generate,--source,order_items,--date,$DAY"
generate "generate,--source,order_items,--date,$EARLIER,--revision,$(date -u +%H%M)"
wait_for_processing
say "after"; show
