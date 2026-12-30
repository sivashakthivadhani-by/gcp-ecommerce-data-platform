#!/usr/bin/env bash
# Scenario 12: delete one customer from every layer and show the evidence.
source "$(dirname "$0")/lib.sh"

CUSTOMER="${1:-CUST-4242}"
say "before: $CUSTOMER"
# Contact columns carry a policy tag, so even the operator cannot read them; only ids are shown.
bqq "SELECT customer_id, customer_token, updated_at FROM pii_vault.customer WHERE customer_id='$CUSTOMER'"
TOKEN="$(bqv "SELECT customer_token FROM pii_vault.customer WHERE customer_id='$CUSTOMER'")"
bqq "SELECT COUNT(*) orders_linked FROM curated.fact_orders WHERE customer_token='$TOKEN'"

say "run the deletion job"
gcloud run jobs execute customer-deletion --region "$REGION" --project "$PROJECT" --wait --args="$CUSTOMER" 2>&1 | grep -E "successfully|failed" | head -n 1

say "evidence record"
bqq "SELECT layer, action, affected, completed_at FROM ops.deletion_evidence WHERE customer_id='$CUSTOMER' ORDER BY completed_at"
say "after"
bqq "SELECT COUNT(*) vault_rows FROM pii_vault.customer WHERE customer_id='$CUSTOMER'"
bqq "SELECT COUNT(*) orders_linked_to_old_token FROM curated.fact_orders WHERE customer_token='$TOKEN'"
echo "snapshot files still naming the customer: $(gcloud storage cat "gs://$PROJECT-raw/customers/**/*.csv" 2>/dev/null | grep -c "^$CUSTOMER," || true)"
