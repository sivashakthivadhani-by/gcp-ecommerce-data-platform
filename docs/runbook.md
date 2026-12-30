# Runbook

All commands run from the repository root in a Bash shell, signed in with `gcloud`.

```bash
export PROJECT=<project-id> REGION=us-central1
source scripts/scenarios/lib.sh   # gives: bqq, airflow_cli, extract, generate, events
```

## Where to look

| Question | Where |
|---|---|
| What is running or failed? | Airflow UI (below) or `airflow_cli dags list-runs process` |
| Is a date final, and if not why? | `bqq "SELECT * FROM ops.partition_status WHERE partition_date='YYYY-MM-DD'"` or status-api |
| Why did quality fail? | `bqq "SELECT * FROM ops.dq_results WHERE NOT passed ORDER BY checked_at DESC LIMIT 20"` |
| Alerts and events | Cloud Logging, log `pipeline-events`; dashboard "Data platform" |
| Spark errors | Dataproc > Batches > the batch id starting `p-` |

**Open the Airflow UI** (no public access; an IAP tunnel is used):

```bash
gcloud compute ssh airflow --zone $REGION-a --tunnel-through-iap -- -L 8080:localhost:8080
# password for user admin:
gcloud compute ssh airflow --zone $REGION-a --tunnel-through-iap --command "sudo cat /opt/airflow/state/passwords.json"
```

Then browse to http://localhost:8080.

## How processing recovers by itself

The `process` DAG handles everything published in the raw bucket that `ops.file_log` does not list
as processed. A failed run records nothing, so the next run retries the same inputs. No manual
bookkeeping is needed after fixing the cause; trigger `process` to avoid waiting:

```bash
airflow_cli dags trigger process
```

## Rerun a date

```bash
airflow_cli "dags trigger replay --conf '{\"from_date\":\"2026-12-01\",\"to_date\":\"2026-12-01\"}'"
```

This reprocesses the date from raw and merges over the existing rows, which is safe to repeat.
Add `\"rebuild\":true` to delete the date from curated and processed first. Use the whole range of
history for a full rebuild. Limit: raw customer snapshots are deleted after 14 days, so older
customer history cannot be rebuilt from raw.

## Backfill

```bash
# fetch a date range from the API again, two windows at a time
airflow_cli "dags trigger backfill_orders --conf '{\"from_date\":\"2026-12-01\",\"to_date\":\"2026-12-14\"}'"
# or create scheduled 30-minute runs for a short range
airflow_cli backfill create --dag-id ingest_orders --from-date 2026-12-30T00:00:00 --to-date 2026-12-30T06:00:00
```

## A late items file

Nothing to do. The date shows `PROVISIONAL` ("items file not received"), the file is ingested within
15 minutes of arriving and the date is re-evaluated. If the sensor alerts at 12:00 UTC, contact the
producer. To simulate the arrival: `generate "generate,--source,order_items,--date,YYYY-MM-DD"`.

## A broken file

| Alert | Meaning | Action |
|---|---|---|
| `schema_breaking_change` | A required column is missing. The file has a `_REJECTED` marker and never reached raw. | Ask the producer to resend (a new revision is picked up automatically). If the contract really changed, update `contracts/<source>.yaml`, run `terraform apply`, delete the `_REJECTED` object. |
| `quality_failure` | More than 1% bad rows. Nothing was published. Files are listed as `rejected:` in `ops.file_log`. | Get a corrected file. To retry the same file (for example after raising the threshold): `bqq "DELETE FROM ops.file_log WHERE source='rejected:order_items' AND file='<folder>'"` |
| `checksum mismatch` | The file does not match its `_SUCCESS` marker. | Ask the producer to resend both. |

## Replay quarantined rows

Rejected rows, each with a `reason` code, are in `gs://$PROJECT-quarantine/<source>/run_id=<run>/`.
Correct them into a CSV with the original header, then:

```bash
scripts/resend_rows.sh order_items 2026-12-20 fixed.csv
```

## Rotate the API token

```bash
terraform -chdir=infra apply -replace=random_password.orders_api_token
gcloud run services update orders-api --region $REGION --update-labels rotated=$(date +%s)
```

The extractor job reads the latest secret version on its next execution. Extractions that start
between the two commands fail with 401 and are retried by Airflow.

## Rotate the tokenization key

Tokens are derived from this key, so a new key changes every customer token. This is a planned
migration and is **not automated**:

1. Pause `process`.
2. `terraform -chdir=infra apply -replace=random_password.tokenization_key`
3. Trigger `replay` with `rebuild` for the whole history, after truncating `curated.dim_customer`.
4. Unpause, then check `marts.marketing_audience` and a sample customer through pii-lookup.

History older than the 14-day raw retention cannot be rebuilt this way. Before rotating in a real
system, build an old-to-new token mapping from the vault and re-key in place instead.

## Process a deletion request (within 72 hours)

```bash
gcloud run jobs execute customer-deletion --region $REGION --wait --args=CUST-123
bqq "SELECT * FROM ops.deletion_evidence WHERE customer_id='CUST-123' ORDER BY completed_at"
```

The job is safe to rerun. Pause `process` first (`airflow_cli dags pause process`), wait until no run is active,
run the job, unpause, then trigger `process` to rebuild marts.

What remains for a while, and for how long:

| Where | Retention |
|---|---|
| BigQuery time travel | 48 hours for the vault, 7 days for other datasets, followed by 7 days of fail-safe |
| Cloud Storage | Nothing: soft delete and versioning are off on data buckets |
| `ops.pii_audit`, `ops.deletion_requests` | Kept on purpose: the audit trail, and the list that stops the customer reappearing |
| Cloud Logging | 30 days; holds customer ids, not contact details |
| Source systems | Outside this platform; new snapshots are suppressed on arrival |

## Cost control

```bash
terraform -chdir=infra apply -var schedules_paused=true    # stop generating files
gcloud compute instances stop airflow --zone $REGION-a     # stops all orchestration
gcloud compute instances start airflow --zone $REGION-a    # Airflow restarts and catches up
```

## Deploy and tear down

```bash
cp infra/terraform.tfvars.example infra/terraform.tfvars   # fill in
scripts/deploy.sh                                          # infrastructure, images, services, Airflow
PROJECT=$PROJECT scripts/bootstrap_data.sh                 # first data load
scripts/teardown.sh --yes-delete-everything                # removes everything
```
