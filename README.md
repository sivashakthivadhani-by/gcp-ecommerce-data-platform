# E-commerce Data Platform on Google Cloud

A data platform that ingests e-commerce data from an unreliable REST API and from late, changing files, processes it with Spark, orchestrates it with Airflow and serves governed data in BigQuery.

**Status:** in development. Setup instructions, architecture and design decisions will be added as each part is built.

## Planned flow

```
orders-api (Cloud Run) ── orders-extractor ─┐
                                            ├─> GCS raw ─> Spark ─> GCS processed ─> BigQuery ─> status-api
file-generator ── GCS landing ──────────────┘                                                    pii-lookup
```

Airflow orchestrates the pipeline. Terraform creates the infrastructure.

## Repository layout

| Folder | Contents |
|---|---|
| `infra/` | Terraform for all Google Cloud resources |
| `services/` | `orders-api`, `file-generator`, `orders-extractor`, `status-api`, `pii-lookup` |
| `spark/` | PySpark jobs |
| `dags/` | Airflow DAGs |
| `sql/` | Versioned BigQuery SQL |
| `contracts/` | One data contract (YAML) per source |
| `tests/` | Unit tests |
| `docs/` | Runbook, analysis document and scenario evidence |

All data is synthetic. No real personal data is used.
