-- Incremental, idempotent load of orders and reconciliation.
-- An older version of an order can never overwrite a newer one, whatever order runs arrive in.

DECLARE days ARRAY<DATE> DEFAULT (
  SELECT ARRAY_AGG(DISTINCT order_date IGNORE NULLS) FROM `{{ params.project }}.staging.order_facts_{{ params.suffix }}`
);

BEGIN TRANSACTION;

MERGE `{{ params.project }}.curated.fact_orders` t
USING (
  SELECT order_id, customer_token, order_status, order_total, currency,
         CAST(fx_rate AS NUMERIC) AS fx_rate, order_total_usd, created_at, updated_at, order_date,
         source_run_id, processing_run_id
  FROM `{{ params.project }}.staging.order_facts_{{ params.suffix }}`
  WHERE reconciliation_status != 'order_pending'
) s
ON t.order_date IN UNNEST(days) AND t.order_date = s.order_date AND t.order_id = s.order_id
WHEN MATCHED AND s.updated_at >= t.updated_at AND (
  s.updated_at > t.updated_at
  OR s.order_status != t.order_status
  OR IFNULL(s.order_total_usd, -1) != IFNULL(t.order_total_usd, -1)
) THEN UPDATE SET
  customer_token = s.customer_token, order_status = s.order_status, order_total = s.order_total,
  currency = s.currency, fx_rate = s.fx_rate, order_total_usd = s.order_total_usd,
  updated_at = s.updated_at, source_run_id = s.source_run_id, processing_run_id = s.processing_run_id
WHEN NOT MATCHED THEN INSERT ROW;

MERGE `{{ params.project }}.curated.reconciliation` t
USING (
  SELECT order_id, order_date, order_total, items_total, item_count, reconciliation_status, processing_run_id
  FROM `{{ params.project }}.staging.order_facts_{{ params.suffix }}`
) s
ON t.order_date IN UNNEST(days) AND t.order_date = s.order_date AND t.order_id = s.order_id
WHEN MATCHED AND (
  t.reconciliation_status != s.reconciliation_status
  OR IFNULL(t.items_total, -1) != IFNULL(s.items_total, -1)
  OR IFNULL(t.order_total, -1) != IFNULL(s.order_total, -1)
) THEN UPDATE SET
  order_total = s.order_total, items_total = s.items_total, item_count = s.item_count,
  reconciliation_status = s.reconciliation_status, processing_run_id = s.processing_run_id
WHEN NOT MATCHED THEN INSERT ROW;

COMMIT TRANSACTION;

-- Inferred members for customers that no snapshot has delivered yet.
INSERT INTO `{{ params.project }}.curated.dim_customer`
  (customer_token, region, segment, marketing_consent, is_inferred, valid_from, valid_to, is_current, source_date, source_run_id)
SELECT DISTINCT s.customer_token, 'UNKNOWN', 'UNKNOWN', 'N', TRUE,
  TIMESTAMP('1900-01-01'), TIMESTAMP('9999-12-31'), TRUE, DATE '1900-01-01', '{{ params.run_id }}'
FROM `{{ params.project }}.staging.order_facts_{{ params.suffix }}` s
LEFT JOIN `{{ params.project }}.curated.dim_customer` d USING (customer_token)
WHERE s.customer_token IS NOT NULL AND d.customer_token IS NULL;
