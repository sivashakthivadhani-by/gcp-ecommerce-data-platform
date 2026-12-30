#!/usr/bin/env bash
# Scenario 11: the analyst is denied personal data; support succeeds and is audited.
source "$(dirname "$0")/lib.sh"

URL="$(service_url pii-lookup)"
sa() { echo "sa-$1@$PROJECT.iam.gserviceaccount.com"; }
id_token() { gcloud auth print-identity-token --impersonate-service-account="$(sa "$1")" --include-email --audiences="$URL" 2>/dev/null; }
query_as() {
  local token; token="$(gcloud auth print-access-token --impersonate-service-account="$(sa "$1")" 2>/dev/null)"
  curl -s -m 60 -X POST "https://bigquery.googleapis.com/bigquery/v2/projects/$PROJECT/queries" -H "Authorization: Bearer $token" \
    -H "Content-Type: application/json" -d "{\"query\":\"$2\",\"useLegacySql\":false,\"location\":\"$REGION\"}" |
    python -c "import sys,json; r=json.load(sys.stdin); print('DENIED:', r['error']['message']) if 'error' in r else print('ALLOWED, first row:', [c['v'] for c in r['rows'][0]['f']])"
}

say "analyst queries a mart"; query_as analyst "SELECT COUNT(*) FROM marts.marketing_audience"
say "analyst queries the vault"; query_as analyst "SELECT email FROM pii_vault.customer LIMIT 1"
say "analyst calls pii-lookup"; curl -s -o /dev/null -w "HTTP %{http_code}\n" -m 60 -H "Authorization: Bearer $(id_token analyst)" "$URL/v1/customers/CUST-10/contact"
say "who may invoke pii-lookup"; gcloud run services get-iam-policy pii-lookup --region "$REGION" --project "$PROJECT" --flatten="bindings[].members" --format="value(bindings.role,bindings.members)"
say "support calls pii-lookup (synthetic data)"; curl -s -w "  [HTTP %{http_code}]\n" -m 90 -H "Authorization: Bearer $(id_token support)" "$URL/v1/customers/CUST-10/contact"
say "audit trail"; bqq "SELECT requested_at, caller, customer_id, outcome FROM ops.pii_audit ORDER BY requested_at DESC LIMIT 3"
