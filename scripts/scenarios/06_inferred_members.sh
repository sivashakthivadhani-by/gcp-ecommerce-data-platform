#!/usr/bin/env bash
# Scenario 6: customers and products seen before their snapshot are inferred, then resolved.
source "$(dirname "$0")/lib.sh"

COUNTS="SELECT 'customer' dimension, COUNTIF(is_inferred) inferred, COUNT(*) versions FROM curated.dim_customer
  UNION ALL SELECT 'product', COUNTIF(is_inferred), COUNT(*) FROM curated.dim_product"
say "inferred members now"; bqq "$COUNTS"
# The longest-waiting members, which the next snapshot and catalog are sure to contain.
TOKEN="$(bqv "SELECT d.customer_token FROM curated.dim_customer d JOIN curated.fact_orders o USING (customer_token)
  WHERE d.is_inferred GROUP BY 1 ORDER BY MIN(o.created_at) LIMIT 1")"
PRODUCT="$(bqv "SELECT product_id FROM curated.dim_product WHERE is_inferred ORDER BY CAST(SUBSTR(product_id, 2) AS INT64) LIMIT 1")"
say "one example of each"
bqq "SELECT customer_token, region, segment, is_inferred, source_date FROM curated.dim_customer WHERE customer_token='$TOKEN'"
bqq "SELECT product_id, category, list_price, is_inferred, source_date FROM curated.dim_product WHERE product_id='$PRODUCT'"

say "the next snapshot and catalog arrive"
generate "generate,--source,customers,--date,$(date -u -d '+1 day' +%F)"
generate "generate,--source,products,--date,$(date -u -d 'next sunday' +%F)"
wait_for_processing
say "after"; bqq "$COUNTS"
bqq "SELECT customer_token, region, segment, is_inferred, source_date FROM curated.dim_customer WHERE customer_token='$TOKEN'"
bqq "SELECT product_id, category, list_price, is_inferred, source_date FROM curated.dim_product WHERE product_id='$PRODUCT'"
