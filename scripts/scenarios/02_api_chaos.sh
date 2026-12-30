#!/usr/bin/env bash
# Scenario 2: 30% 429 and 10% 5xx. Set MINUTES=60 for the full hour.
source "$(dirname "$0")/lib.sh"

MINUTES="${MINUTES:-10}"
URL="$(service_url orders-api)"
ADMIN="$(secret orders-api-admin-token)"
chaos() { curl -sf -m 90 -X PUT "$URL/admin/chaos" -H "Authorization: Bearer $ADMIN" -H "Content-Type: application/json" -d "$1"; echo; }
restore() { say "restoring default chaos"; chaos '{}'; }
trap restore EXIT

# These runs are outside the Airflow pool, so each is slowed to 1.2 requests/s: together with a
# scheduled extraction (2/s) the total stays under the API limit of 5/s.
say "chaos: 30% 429, 10% 5xx, for $MINUTES minutes"
chaos '{"rate_429":0.3,"rate_5xx":0.1}'
started="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
deadline=$(($(date +%s) + MINUTES * 60))
day=1
while (($(date +%s) < deadline)); do
  # two extractions in parallel, as the Airflow pool allows
  for offset in 0 1; do
    d=$(printf '2026-11-%02d' $((day + offset)))
    n=$(printf '2026-11-%02d' $((day + offset + 1)))
    extract "WINDOW_START=${d}T00:00:00Z,WINDOW_END=${n}T00:00:00Z,RUN_ID=chaos-$d,FORCE=true,PAGE_SIZE=1000,RATE_LIMIT_RPS=1.2" &
  done
  wait
  day=$((day % 26 + 2))
done

logs() { gcloud logging read "resource.type=cloud_run_revision AND resource.labels.service_name=orders-api AND timestamp>=\"$started\" AND $1" --project "$PROJECT" --limit 5000 --format="value(timestamp)" | wc -l; }
sleep 30
say "what the API did"
echo "pages served (200)          : $(logs 'jsonPayload.message="page served"')"
echo "injected 429                : $(logs 'jsonPayload.reason="chaos_429"')"
echo "injected 5xx                : $(logs 'jsonPayload.reason="chaos_5xx"')"
echo "hard rate limit exceeded    : $(logs 'jsonPayload.reason="hard_limit"')"
runs() { gcloud logging read "resource.type=cloud_run_job AND resource.labels.job_name=orders-extractor AND timestamp>=\"$started\" AND jsonPayload.message=\"$1\"" \
  --project "$PROJECT" --limit 2000 --format="value(timestamp.date('%H:%M:%S'),jsonPayload.run_id,jsonPayload.requests,jsonPayload.http_429,jsonPayload.http_5xx,jsonPayload.error)"; }
say "extraction runs"
published="$(runs "window published")"
failed="$(runs "extraction failed")"
echo "published                   : $(grep -c . <<<"$published" || true)"
echo "failed cleanly              : $(grep -c . <<<"$failed" || true)"
say "failed runs, if any"; echo "$failed" | head -n 10
say "last published runs (time, run, requests, 429s, 5xx)"; head -n 15 <<<"$published"
