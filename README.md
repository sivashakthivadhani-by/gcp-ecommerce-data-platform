# E-commerce Data Platform on Google Cloud

A data platform that ingests e-commerce data from an unreliable REST API and from late, changing files, processes it with Spark, orchestrates it with Airflow and serves governed data in BigQuery. The unreliable source systems are part of the project, so every failure can be reproduced on demand. All data is synthetic.

- [Analysis (PowerPoint)](docs/analysis.pptx)
- [Runbook](docs/runbook.md)
- [Data contracts](contracts/)
- [Orders API specification](services/orders-api/openapi.json) (OpenAPI)
- [Scenario evidence](docs/evidence/) and [scenario scripts](scripts/scenarios/)

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    API[orders-api<br/>Cloud Run]
    FG[file-generator<br/>Cloud Run job + Scheduler]
  end
  subgraph Ingestion
    EX[orders-extractor<br/>Cloud Run job]
    LAND[(GCS landing)]
    RAW[(GCS raw)]
  end
  subgraph Processing
    SPARK[PySpark<br/>Dataproc Serverless]
    PROC[(GCS processed<br/>Parquet)]
    Q[(GCS quarantine)]
  end
  subgraph BigQuery
    STG[staging] --> DQ{quality gate} --> CUR[curated] --> MARTS[marts]
    VAULT[(pii_vault)]
    OPS[(ops)]
  end
  API --> EX --> RAW
  FG --> LAND -->|contract + checksum| RAW
  RAW --> SPARK --> PROC
  SPARK --> Q
  SPARK --> STG
  SPARK --> VAULT
  MARTS --> USERS[analysts, finance, ops, marketing]
  OPS --> STATUS[status-api]
  VAULT --> LOOKUP[pii-lookup<br/>support only, audited]
  AF[Airflow on a VM] -.orchestrates.-> EX & SPARK & DQ
  MON[Cloud Logging and Monitoring] -.alerts.-> MAIL[e-mail]
```

| DAG | Schedule | Purpose |
|---|---|---|
| `ingest_orders` | every 30 minutes | Extract the orders changed in the run's data interval |
| `ingest_daily_files` | 00:10 UTC | Wait for items, customers and FX, with cut-offs |
| `ingest_weekly_products` | Sunday 00:15 UTC | Wait for the catalog |
| `ingest_new_files` | every 15 minutes | Pick up late files and corrected resends |
| `process` | when data arrives (Airflow Assets) | Spark, quality gate, merge, marts, partition status |
| `finance_cutoff` | 06:00 UTC | Record whether yesterday is final |
| `freshness_monitor` | every 15 minutes | Check the 60-minute freshness promise |
| `backfill_orders`, `replay` | on demand | Backfill a range; rebuild from raw |

## Scenario results

Each scenario is one script in [scripts/scenarios](scripts/scenarios/); its output is in [docs/evidence](docs/evidence/), with a [summary](docs/evidence/README.md).

<!-- results:start -->
| # | Scenario | Result | What the evidence shows |
|---|---|---|---|
| 1 | [Extractor killed after page 50, rerun](docs/evidence/01_kill_and_rerun.txt) | Passed | Nothing published by the killed run; rerun checksum equals a clean run (36,495 orders) |
| 2 | [API chaos, 30% 429 and 10% 5xx](docs/evidence/02_api_chaos.txt) | Passed | Full hour: 58 of 58 runs published, 493 injected 429s, 168 5xx, hard rate limit exceeded 0 times |
| 3 | [14-day parallel backfill](docs/evidence/03_backfill.txt) | Passed | 0 orders lost, added or altered; 0 rate-limit rejections |
| 4 | [20-day-old order refunded](docs/evidence/04_late_refund.txt) | Passed | Order, revenue and partition revision (2 to 3) corrected |
| 5 | [Items file late, corrected file for D-4](docs/evidence/05_late_and_corrected_items.txt) | Passed | PROVISIONAL then FINAL; D-4 rebuilt, reconciliation and revision updated |
| 6 | [Unknown customer and product](docs/evidence/06_inferred_members.txt) | Passed, after a fix | Placeholders created and resolved; a duplicate found in this run was fixed |
| 7 | [Customer changes region mid-month](docs/evidence/07_region_change.txt) | Passed | Query 6 shows point-in-time and current-region figures |
| 8 | [0.05% then 5% malformed rows](docs/evidence/08_malformed_rows.txt) | Passed | 0.05% quarantined and continued; 5% failed, alerted, totals unchanged |
| 9 | [Additive and breaking schema change](docs/evidence/09_schema_drift.txt) | Passed | New column flowed through; rename blocked, alert names source and column |
| 10 | [Two runs at once](docs/evidence/10_concurrent_runs.txt) | Passed | One published, the other was refused by the lock |
| 11 | [Analyst denied, support audited](docs/evidence/11_access_control.txt) | Passed | Vault and lookup denied to analyst; support succeeded and was audited |
| 12 | [Deletion request](docs/evidence/12_deletion.txt) | Passed | Removed or re-keyed in every layer; 0 rows still linked |
<!-- results:end -->

## Setup from an empty project

Needs a billing-enabled Google Cloud project, `gcloud` (with `bq`), Terraform 1.9+, Python 3.10+ and Bash.

```bash
gcloud auth login && gcloud auth application-default login
gcloud config set project <project-id>
cp infra/terraform.tfvars.example infra/terraform.tfvars   # fill in four values
scripts/deploy.sh                                          # one command: infrastructure, images, services, Airflow
PROJECT=<project-id> scripts/bootstrap_data.sh             # 60 days of files and order history
```

A deployment from an empty project has not been timed end to end; the infrastructure part is expected to take 10 to 15 minutes. Loading 60 days of history took about an hour (extraction plus the first full processing run), so the data load does not fit inside a 20-minute redeployment; see [Known limitations](#known-limitations).

Tests: `gcloud builds submit . --config tests/cloudbuild.yaml` (Linux with Java, the same Spark line as production).

## Consumer guarantees

| Consumer | How it is met | Guarantee |
|---|---|---|
| Operations: order status by region | `marts.order_status_by_region` | At most 60 minutes behind: 30-minute extraction plus processing. Alert when breached. Numbers may change. |
| Finance: daily sales | `marts.daily_region_sales` and `ops.partition_status` | `FINAL` means the day is over, its items file is processed, every FX rate exists and blocking checks passed. |
| Analysts | `marts`, `curated` | Stable customer token; no access to names, e-mails, phones or addresses. |
| Marketing | `marts.marketing_audience` (view) | Consent is evaluated when the view is queried, as of the latest loaded snapshot. |
| Support | `pii-lookup` | IAM-authenticated, every call audited, no audit means no data. |
| Privacy | `customer-deletion` job | Removes or unlinks in every layer and writes evidence. |

**Operations and finance converge** because both read the same `curated.fact_orders`. There is no separate fast path that could disagree.

**"Final" is not "immutable".** An order can be refunded up to 30 days after creation. A final date that changes keeps being served, its `revision` number goes up, and `may_restate_until` shows the last day that can happen.

**Late items file.** At 06:00 whatever has arrived is already published and the date is `PROVISIONAL` with the reason. It becomes `FINAL` on the processing run after the file arrives.

## Quality gates

| Check | Where | Blocks publishing |
|---|---|---|
| Contract columns and file checksum | ingestion | yes, for that file |
| More than 1% malformed rows in a source (0% for FX) | Spark | yes |
| Duplicate order ids, missing keys, negative totals | `sql/dq` | yes |
| More than 10% of orders disagreeing with their items | `sql/dq` | yes |
| Item lines without an order, freshness, volume drop | `sql/dq` | no, recorded; the first keeps the date provisional |

## Table catalogue

Curated, vault and mart tables carry column descriptions, an `owner` label and a `classification` label.

| Table | Grain | Partition | Cluster | Load | Why |
|---|---|---|---|---|---|
| `staging.*_<run>` | as the source, per run | none | none | overwrite per run | Isolates runs; expires after 3 days |
| `curated.fact_orders` | order | `order_date` | `order_status, customer_token` | MERGE | Updates up to 30 days old touch only their dates; newer `updated_at` wins |
| `curated.fact_order_lines` | order, item | `order_date` | `product_id, order_id` | MERGE | Corrected files replace lines in place |
| `curated.reconciliation` | order id from either side | `order_date` | `reconciliation_status` | MERGE | Status changes as items or orders arrive |
| `curated.dim_customer` | customer version | none | `customer_token` | MERGE (SCD2) | Small; history of region, segment, consent |
| `curated.dim_product` | product version | none | `product_id` | MERGE (SCD2) | Small; history of category and price |
| `curated.fx_rates` | date, currency | `date` | none | MERGE | Looked up by date |
| `pii_vault.customer` | customer | none | `customer_id` | MERGE | Current contact details only; looked up by id |
| `marts.daily_region_sales` | date, region | `order_date` | none | rebuild | Query 1 |
| `marts.frequent_customers` | customer | none | none | rebuild | Query 2 |
| `marts.daily_revenue_growth` | calendar date | none | none | rebuild | Query 3; days without orders count as 0 |
| `marts.top_products_monthly` | month, product | none | none | rebuild | Query 4; `RANK` keeps ties |
| `marts.reconciliation_exceptions` | order | view | | view | Query 5; grace window depends on the current time |
| `marts.monthly_region_revenue` | month, region | none | none | rebuild | Query 6 |
| `marts.repeat_purchase_rate_30d` | day, segment | none | none | rebuild | Query 7 |
| `marts.marketing_audience` | customer | view | | view | Query 8; consent at time of use |
| `marts.order_status_by_region` | date, region, status | view | | view | Operations |
| `ops.partition_status` | dataset, date | none | none | MERGE | Drives status-api |
| `ops.file_log`, `pipeline_runs`, `dq_results`, `pii_audit`, `deletion_requests`, `deletion_evidence` | one event | none | none | append | Small audit trails; never rewritten |

Marts are rebuilt rather than merged: at this size a full rebuild takes seconds and cannot drift from curated.

SQL: [sql/marts](sql/marts/), [sql/load](sql/load/), [sql/dq](sql/dq/), [sql/ops](sql/ops/).

## Design decisions and trade-offs

| Decision | Why | Cost of the choice |
|---|---|---|
| Source data is generated from a seed, not stored | Files and API agree, runs are reproducible, no database | The "background process" is a virtual clock: orders appear and change as time passes |
| Partial extractions are invisible: attempt folder, then manifest, then `_SUCCESS` | A killed job leaves nothing a reader will use | A rerun fetches the whole window again |
| Expiring lease per window, `max_active_runs=1` for processing | Two runs cannot write the same data | A killed run blocks its window for up to 2 minutes |
| Airflow pool of 2 and a 2 request/s client limiter | The API limit of 5/s holds even during backfills | Manual runs outside Airflow are not counted by the pool |
| One Spark job for every frequency | One implementation of validation and tokenization; views converge | A serverless batch has a start-up delay, so freshness is about 30-40 minutes, not seconds |
| `process` works out its inputs from raw minus `ops.file_log` | Failures recover on the next run with no watermark to repair | Listing the bucket grows with history |
| `MERGE` only newer `updated_at` | Safe against reruns and out-of-order runs | A source that changes data without moving `updated_at` is only picked up if values differ |
| Contracts in YAML, enforced at ingestion and in Spark | Breaking changes are stopped before processing | Contract changes need a deploy |
| Missing FX rate leaves USD empty and the date provisional | Never silently wrong | Revenue for that date is incomplete until the rate arrives |
| HMAC token; key in Secret Manager | Stable and not reversible without the key | Rotating the key is a migration |
| Self-hosted Airflow on one VM instead of Cloud Composer | A small fraction of the cost for this workload | No high availability; we patch and upgrade it |
| Dataproc Serverless, 1 driver and 2 executors | Nothing runs when idle; fits the trial quota | Fixed small size |

### Spark: joins, skew, partitions, files

- **Orders to customers:** the dimension (about 200,000 rows) is **broadcast**. One "marketplace" customer holds about 5% of orders; broadcasting means orders are never shuffled by customer key, so that skew cannot create a slow partition. Adaptive skew-join handling is also on.
- **Orders to FX and products:** tiny, broadcast.
- **Orders to order lines:** shuffle join on `order_id`, which is evenly distributed.
- **Partitioning:** processed data is partitioned by `order_date` (about 17,000 orders a day). Only dates touched by a run are rewritten (dynamic partition overwrite). 32 shuffle partitions suit inputs of this size.
- **File sizing:** output is repartitioned by `order_date`, giving one file per date of a few MB. That is below the ideal of roughly 128-512 MB, accepted here to keep rewrites of single dates cheap.

## PII, security and governance

- Raw personal data exists only in `landing` and `raw` (deleted after 14 days), in the vault and, for rejected customer rows, in `quarantine` (14 days).
- Vault columns carry a policy tag. Reading them needs dataset access **and** the fine-grained reader role. Analysts have neither.
- One service account per service and stage, roles granted on resources where Google Cloud allows it, no keys, no Owner or Editor on any runtime identity.
- Personas: `sa-analyst` (curated and marts), `sa-support` (may invoke pii-lookup only), engineer (project owner; `pii-lookup` still refuses them). In production these would be Google Groups.
- Secrets are generated by Terraform and held in Secret Manager. All endpoints use TLS. The Airflow UI is reachable only through an IAP tunnel.
- **CMEK is not enabled**; Google-managed encryption is used. CMEK would be added on the vault dataset, the raw bucket and Secret Manager where the organisation must control key revocation.
- BigQuery Data Access audit logs are on. Lineage: every row carries the extraction and processing run ids, and Dataplex lineage is enabled for BigQuery and Spark.

## Assumptions

- All timestamps are UTC, and a "day" is a UTC day.
- Revenue counts `completed` orders, converted at the rate of the order's creation date.
- Order items files are named for the creation date of their orders.
- A customer's first known attributes apply to all earlier orders.

## Known limitations

- Run ids are carried as columns into marts 1, 2 and 5. The other marts are traced to source runs through `curated` and Dataplex lineage.
- A deployment from an empty project and `scripts/teardown.sh` have not been run end to end.
- Loading 60 days of history takes longer than the 20-minute redeployment target, so the project is kept running for the review.
- Airflow is a single VM with no failover.
- Tokenization key rotation is documented but not automated.
- Customer history older than 14 days cannot be rebuilt from raw, by design of the retention policy.
- The analyst, support and engineer personas are service accounts, not real groups.
- The `orders-api` rate limit is exact only because the service is capped at one instance.

## At 100 times the volume

- Replace the single broadcast of the customer dimension with a shuffle join and **salt the marketplace key**, or join that one customer separately.
- Autoscale executors, use a table format (Iceberg or Delta) for processed data so that upserts do not rewrite whole partitions, and compact to large files.
- Stream order changes (Pub/Sub and Dataflow or Spark Structured Streaming) instead of polling a REST API.
- Make marts incremental by date instead of rebuilding them.
- Move orchestration to Cloud Composer for availability, and track processed inputs in a table rather than by listing the bucket.

## Cost

A budget with alerts at 25, 50, 90 and 100% is created by Terraform before anything else runs, and it ignores free-trial credits so that alerts fire on real consumption. The main costs are the Airflow VM (running continuously) and Dataproc batches.

**Actual spend, 1 to 30 December 2026** (Billing console, read on 30 December): **₹1.02k gross, fully covered by free-trial credit, ₹0.00 payable**, against a budget of ₹4,000. Billing data can lag real usage by up to a day, and the platform is still running.

![Billing summary](docs/evidence/screenshots/billing.png)

Measured usage for reference, as of 30 December about 12:30 UTC: 31 Dataproc batches using 13.5 DCU-hours in total (including the first load of all history and the failure drills), 27 Cloud Build builds, and one `e2-standard-4` VM running since 06:09 UTC.

## Repository layout

| Folder | Contents |
|---|---|
| `infra/` | Terraform for all Google Cloud resources |
| `services/` | `orders-api`, `file-generator`, `orders-extractor`, `status-api`, `pii-lookup`, `customer-deletion` |
| `spark/` | PySpark job and pure transformation functions |
| `dags/` | Airflow DAGs |
| `sql/` | Versioned BigQuery SQL |
| `contracts/` | One data contract per source |
| `tests/` | Unit tests |
| `scripts/` | Deploy, data load, teardown and one script per scenario |
| `docs/` | Analysis deck, runbook and evidence |
