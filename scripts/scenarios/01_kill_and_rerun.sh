#!/usr/bin/env bash
# Scenario 1: kill the extractor after page 50 of about 75, rerun, compare with a clean run.
source "$(dirname "$0")/lib.sh"

START="${START:-2026-11-05T00:00:00Z}" END="${END:-2026-11-07T06:00:00Z}"
FOLDER="gs://$PROJECT-raw/orders/window=20261105T000000_20261107T060000"
WINDOW="WINDOW_START=$START,WINDOW_END=$END"
gcloud storage rm -r "$FOLDER" >/dev/null 2>&1 || true

digest() { # order records of the published attempt, independent of page boundaries
  local tmp; tmp="$(mktemp -d)"
  local attempt; attempt="$(gcloud storage cat "$FOLDER/_SUCCESS" | python -c 'import json,sys; print(json.load(sys.stdin)["attempt"])' | tr -d '\r')"
  gcloud storage cp "$FOLDER/attempt=$attempt/*.json" "$tmp/" >/dev/null 2>&1
  python - "$tmp" <<'PY'
import hashlib, json, pathlib, sys
rows = [r for f in sorted(pathlib.Path(sys.argv[1]).glob("*.json")) for r in json.loads(f.read_text())["data"]]
unique = sorted({json.dumps(r, sort_keys=True) for r in rows})
ids = {r["order_id"] for r in rows}
print(f"records={len(rows)} unique_orders={len(ids)} digest={hashlib.sha256(''.join(unique).encode()).hexdigest()[:16]}")
PY
}

say "run 1: killed after page 50"
extract "$WINDOW,RUN_ID=drill-killed,FAIL_AFTER_PAGE=50"
say "what the killed run left behind (pages but no manifest and no _SUCCESS)"
echo "pages written: $(gcloud storage ls "$FOLDER/attempt=*/**" | wc -l)"
gcloud storage ls "$FOLDER/" | sed "s#$FOLDER/##"
say "waiting for the dead run's lease to expire"
sleep 125
say "run 2: rerun"
extract "$WINDOW,RUN_ID=drill-rerun"
echo "after rerun : $(digest)"
say "run 3: a clean run of the same window, for comparison"
extract "$WINDOW,RUN_ID=drill-clean,FORCE=true"
echo "clean run   : $(digest)"
