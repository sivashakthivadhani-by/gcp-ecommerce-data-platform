# Scenario evidence

Captured on the running system on 30 December 2026. Each file is the output of the script with the same number in [scripts/scenarios](../../scripts/scenarios/), unedited except that scenario 6 has a marked addendum about a defect it exposed.

<!-- results:start -->
| # | Scenario | Result | What the evidence shows |
|---|---|---|---|
| 1 | [Extractor killed after page 50, rerun](01_kill_and_rerun.txt) | Passed | Nothing published by the killed run; rerun checksum equals a clean run (36,495 orders) |
| 2 | [API chaos, 30% 429 and 10% 5xx](02_api_chaos.txt) | Passed | Full hour: 58 of 58 runs published, 493 injected 429s, 168 5xx, hard rate limit exceeded 0 times |
| 3 | [14-day parallel backfill](03_backfill.txt) | Passed | 0 orders lost, added or altered; 0 rate-limit rejections |
| 4 | [20-day-old order refunded](04_late_refund.txt) | Passed | Order, revenue and partition revision (2 to 3) corrected |
| 5 | [Items file late, corrected file for D-4](05_late_and_corrected_items.txt) | Passed | PROVISIONAL then FINAL; D-4 rebuilt, reconciliation and revision updated |
| 6 | [Unknown customer and product](06_inferred_members.txt) | Passed, after a fix | Placeholders created and resolved; a duplicate found in this run was fixed |
| 7 | [Customer changes region mid-month](07_region_change.txt) | Passed | Query 6 shows point-in-time and current-region figures |
| 8 | [0.05% then 5% malformed rows](08_malformed_rows.txt) | Passed | 0.05% quarantined and continued; 5% failed, alerted, totals unchanged |
| 9 | [Additive and breaking schema change](09_schema_drift.txt) | Passed | New column flowed through; rename blocked, alert names source and column |
| 10 | [Two runs at once](10_concurrent_runs.txt) | Passed | One published, the other was refused by the lock |
| 11 | [Analyst denied, support audited](11_access_control.txt) | Passed | Vault and lookup denied to analyst; support succeeded and was audited |
| 12 | [Deletion request](12_deletion.txt) | Passed | Removed or re-keyed in every layer; 0 rows still linked |
<!-- results:end -->

Also: [status_api.txt](status_api.txt), sample responses of the status API.

## Screenshots

Cropped to remove personal account details.

**Alert e-mail** received for the 5% malformed rows in [scenario 8](08_malformed_rows.txt); the run id matches the rejected file there.

![Alert e-mail](screenshots/alert_email.png)

**Task failure e-mail** carrying DAG, task, date, error and log link. The log link opens through the IAP tunnel to Airflow.

![Task failure e-mail](screenshots/alert_task_failed.png)

**Airflow DAGs.** Times are shown in IST (UTC+5:30). The red run of `replay` is a permission defect found in scenario 5 and fixed.

![Airflow DAG list](screenshots/airflow_dags.png)

**The `process` DAG.** Pink squares are steps skipped because a run had no data of that kind. The failed tasks in the last 24 hours come from the deliberate 5% bad-row drills (spark, 13:59 and 16:42 IST) and from defects found during the build and since fixed (spark at 11:49, load_fx on empty runs).

![Airflow process DAG](screenshots/airflow_process.png)

**Monitoring dashboard**, last 12 hours (IST). The two bursts of `429` and `5xx` are the chaos runs of scenario 2; the very high freshness at the start is the first load of 60-day-old history. The pink series in the first chart is the logging library's own start-up entries, which the metric has excluded since this picture was taken.

![Monitoring dashboard](screenshots/dashboard.png)

**Billing summary** for 1 to 30 December.

![Billing summary](screenshots/billing.png)
