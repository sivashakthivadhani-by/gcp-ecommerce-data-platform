-- Decides PROVISIONAL or FINAL for every date this run touched.
-- FINAL: the day is over, its items file is processed, all FX rates exist and quality checks passed.
-- A later change to a date raises its revision, so finance can see that numbers were restated.

MERGE `{{ params.project }}.ops.partition_status` t
USING (
  WITH touched AS (
    SELECT DISTINCT order_date FROM `{{ params.project }}.staging.order_facts_{{ params.suffix }}`
  ),
  orders AS (
    SELECT order_date, COUNT(*) AS row_count,
      COUNTIF(o.order_total_usd IS NULL) AS missing_fx,
      BIT_XOR(FARM_FINGERPRINT(CONCAT(o.order_id, o.order_status, IFNULL(CAST(o.order_total_usd AS STRING), ''),
        IFNULL(CAST(r.items_total AS STRING), '')))) AS fingerprint
    FROM `{{ params.project }}.curated.fact_orders` o
    LEFT JOIN (
      SELECT order_date, order_id, items_total FROM `{{ params.project }}.curated.reconciliation`
      WHERE order_date IN (SELECT order_date FROM touched)
    ) r USING (order_date, order_id)
    WHERE order_date IN (SELECT order_date FROM touched)
    GROUP BY order_date
  ),
  unmatched AS (
    SELECT order_date, SAFE_DIVIDE(COUNTIF(reconciliation_status = 'order_pending'), COUNT(*)) AS share
    FROM `{{ params.project }}.curated.reconciliation`
    WHERE order_date IN (SELECT order_date FROM touched)
    GROUP BY order_date
  ),
  items AS (
    SELECT business_date AS order_date FROM `{{ params.project }}.ops.file_log`
    WHERE source = 'order_items' GROUP BY business_date
  ),
  failed AS (
    SELECT COUNTIF(NOT passed AND severity = 'blocking') AS blocking FROM `{{ params.project }}.ops.dq_results`
    WHERE run_id = '{{ params.run_id }}'
  )
  SELECT o.order_date AS partition_date, o.row_count, o.fingerprint,
    CASE
      WHEN o.order_date >= CURRENT_DATE() THEN 'day still open'
      WHEN i.order_date IS NULL THEN 'items file not received'
      WHEN o.missing_fx > 0 THEN 'FX rate missing'
      WHEN u.share > 0.01 THEN 'orders still missing for received items'
      WHEN f.blocking > 0 THEN 'quality checks failed'
    END AS provisional_reason,
    IF(f.blocking > 0, 'FAILED', 'PASSED') AS dq_result
  FROM orders o
  CROSS JOIN failed f
  LEFT JOIN items i USING (order_date)
  LEFT JOIN unmatched u USING (order_date)
) s
ON t.dataset = 'orders' AND t.partition_date = s.partition_date
WHEN MATCHED THEN UPDATE SET
  status = IF(s.provisional_reason IS NULL, 'FINAL', 'PROVISIONAL'),
  provisional_reason = s.provisional_reason,
  revision = t.revision + IF(t.fingerprint != s.fingerprint, 1, 0),
  row_count = s.row_count, fingerprint = s.fingerprint, dq_result = s.dq_result,
  may_restate_until = DATE_ADD(s.partition_date, INTERVAL 30 DAY),
  last_refreshed_at = CURRENT_TIMESTAMP(), run_id = '{{ params.run_id }}'
WHEN NOT MATCHED THEN INSERT
  (dataset, partition_date, status, provisional_reason, revision, row_count, fingerprint, dq_result,
   may_restate_until, last_refreshed_at, run_id)
  VALUES ('orders', s.partition_date, IF(s.provisional_reason IS NULL, 'FINAL', 'PROVISIONAL'), s.provisional_reason,
   1, s.row_count, s.fingerprint, s.dq_result, DATE_ADD(s.partition_date, INTERVAL 30 DAY),
   CURRENT_TIMESTAMP(), '{{ params.run_id }}');
