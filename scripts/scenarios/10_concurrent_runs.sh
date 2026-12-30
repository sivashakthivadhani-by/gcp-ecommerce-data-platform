#!/usr/bin/env bash
# Scenario 10: two runs for the same data at once; only one writes.
source "$(dirname "$0")/lib.sh"

WINDOW="WINDOW_START=2026-11-10T00:00:00Z,WINDOW_END=2026-11-11T00:00:00Z,FORCE=true"
started="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
say "two extractions of the same window, started together"
extract "$WINDOW,RUN_ID=twin-a" &
extract "$WINDOW,RUN_ID=twin-b" &
wait
sleep 20
gcloud logging read "resource.labels.job_name=orders-extractor AND timestamp>=\"$started\" AND (jsonPayload.message=\"window published\" OR jsonPayload.message=\"extraction failed\")" \
  --project "$PROJECT" --format="value(jsonPayload.run_id,jsonPayload.message,jsonPayload.error,jsonPayload.record_count)"

say "two processing runs triggered together: the second waits (max_active_runs=1)"
airflow_cli "dags trigger process" >/dev/null
airflow_cli "dags trigger process" >/dev/null
sleep 20
airflow_cli "dags list-runs process -o plain" | awk 'NR<=4{print $2, $3}'
