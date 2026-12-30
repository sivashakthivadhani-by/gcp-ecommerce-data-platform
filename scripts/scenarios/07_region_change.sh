#!/usr/bin/env bash
# Scenario 7: a customer changes region mid-month; query 6 shows both views.
source "$(dirname "$0")/lib.sh"

MONTH="${MONTH:-2026-12-01}"
TOKEN="$(bqv "SELECT o.customer_token FROM curated.fact_orders o
  JOIN curated.dim_customer d ON d.customer_token = o.customer_token
  WHERE o.order_status='completed' AND DATE_TRUNC(o.order_date, MONTH)='$MONTH'
  GROUP BY o.customer_token
  HAVING COUNT(DISTINCT d.region)=2 AND COUNT(DISTINCT IF(o.created_at >= d.valid_from AND o.created_at < d.valid_to, d.region, NULL))=2
  ORDER BY COUNT(*) LIMIT 1")"

say "history of a customer who moved"
bqq "SELECT region, segment, valid_from, valid_to, is_current FROM curated.dim_customer WHERE customer_token='$TOKEN' ORDER BY valid_from"
say "that customer's revenue: region at the time of each order vs current region"
bqq "SELECT o.order_date, o.order_total_usd, at_order.region region_at_order, now_.region current_region
  FROM curated.fact_orders o
  JOIN curated.dim_customer at_order ON at_order.customer_token=o.customer_token AND o.created_at>=at_order.valid_from AND o.created_at<at_order.valid_to
  JOIN curated.dim_customer now_ ON now_.customer_token=o.customer_token AND now_.is_current
  WHERE o.customer_token='$TOKEN' AND o.order_status='completed' AND DATE_TRUNC(o.order_date, MONTH)='$MONTH' ORDER BY 1"
say "query 6"
bqq "SELECT * FROM marts.monthly_region_revenue WHERE month='$MONTH' ORDER BY region"
