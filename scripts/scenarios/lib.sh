# Shared helpers for the scenario scripts. Source it; do not run it.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TFVARS="$ROOT/infra/terraform.tfvars"
PROJECT="${PROJECT:-$(sed -n 's/^project_id *= *"\(.*\)".*/\1/p' "$TFVARS")}"
REGION="${REGION:-us-central1}"
export PYTHONWARNINGS=ignore

say() { printf '\n=== %s\n' "$*"; }

bqq() { # run a query, print a table
  bq query --project_id="$PROJECT" --location="$REGION" --use_legacy_sql=false --format=pretty "$1" 2>&1 | grep -v -i "waiting on" || true
}
bqv() { # run a query, print only the first value
  bq query --project_id="$PROJECT" --location="$REGION" --use_legacy_sql=false --format=csv "$1" 2>/dev/null | tail -n 1 | tr -d '\r'
}

airflow_cli() {
  gcloud compute ssh airflow --zone "$REGION-a" --project "$PROJECT" --tunnel-through-iap --quiet --command \
    "cd /opt/airflow && sudo docker compose -f synced/docker-compose.yaml --env-file .env exec -T scheduler airflow $*" 2>/dev/null
}

service_url() { gcloud run services describe "$1" --region "$REGION" --project "$PROJECT" --format='value(status.url)' | tr -d '\r'; }
secret() { gcloud secrets versions access latest --secret "$1" --project "$PROJECT"; }

extract() { # extract "KEY=VALUE,..."  runs the extractor job and waits
  gcloud run jobs execute orders-extractor --region "$REGION" --project "$PROJECT" --wait --update-env-vars "$1" 2>&1 |
    grep -E -o "Execution \[[a-z0-9-]+\] has (successfully completed|failed)|failed to complete" | head -n 1 || true
}

generate() { # generate "args" ["ENV=VALUE"]
  local env_flag=()
  [[ -n "${2:-}" ]] && env_flag=(--update-env-vars "$2")
  gcloud run jobs execute file-generator --region "$REGION" --project "$PROJECT" --wait "${env_flag[@]}" --args="$1" 2>&1 |
    grep -E -o "Execution \[[a-z0-9-]+\] has (successfully completed|failed)" | head -n 1 || true
}

events() { # events <minutes> <jsonPayload filter>
  gcloud logging read "logName=\"projects/$PROJECT/logs/pipeline-events\" AND $2" --project "$PROJECT" \
    --freshness="${1}m" --limit 20 --format="value(timestamp.date('%H:%M:%S'),jsonPayload)" 2>/dev/null | cut -c1-400
}

run_state() { # run_state <dag> [run_id]  state of that run, or of the latest; "unknown" if unreadable
  airflow_cli "dags list-runs $1 -o json" | python -c "
import json, sys
try:
    runs = json.load(sys.stdin)
    wanted = '${2:-}'
    if wanted:
        print(next((r['state'] for r in runs if r['run_id'] == wanted), 'queued'))
    else:
        print(max(runs, key=lambda r: r['run_after'])['state'])
except (ValueError, KeyError):
    print('unknown')  # a dropped SSH connection: ask again
" | tr -d '\r' || echo unknown
}

wait_for_processing() { # ingest new files, then run `process` and wait for that particular run
  say "waiting for the pipeline (ingest, Spark, SQL)"
  airflow_cli "dags trigger ingest_new_files" >/dev/null || true
  sleep 90
  local run="drill-$(date +%s)" state=queued
  airflow_cli "dags trigger process --run-id $run" >/dev/null
  for _ in $(seq 1 60); do
    sleep 30
    state="$(run_state process "$run")"
    [[ "$state" == success || "$state" == failed ]] && break
  done
  echo "process run $run: $state"
}
