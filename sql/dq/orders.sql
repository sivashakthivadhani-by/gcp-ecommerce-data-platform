-- Quality gate on this run's staging data, before anything is published.
-- Results are kept in ops.dq_results; a failed blocking check stops the run.

CREATE TEMP TABLE results AS
WITH facts AS (
  SELECT * FROM `{{ params.project }}.staging.order_facts_{{ params.suffix }}`
),
orders AS (
  SELECT * FROM facts WHERE reconciliation_status != 'order_pending'
),
daily AS (
  SELECT order_date, COUNT(*) AS orders FROM orders
  WHERE order_date < CURRENT_DATE() GROUP BY order_date
),
typical AS (
  SELECT APPROX_QUANTILES(orders, 2)[OFFSET(1)] AS median_orders FROM daily
)
SELECT 'uniqueness_order_id' AS check_name, 'blocking' AS severity,
  COUNT(*) - COUNT(DISTINCT order_id) AS observed, 0.0 AS threshold FROM facts
UNION ALL
SELECT 'not_null_keys', 'blocking',
  COUNTIF(order_id IS NULL OR customer_token IS NULL OR order_date IS NULL OR updated_at IS NULL), 0 FROM orders
UNION ALL
SELECT 'range_order_total', 'blocking', COUNTIF(order_total < 0), 0 FROM orders
UNION ALL
-- A warning, not a gate: items may legitimately arrive before the API returns the order.
-- Such dates stay PROVISIONAL (see ops/partition_status.sql).
SELECT 'referential_share_items_without_order', 'warning',
  SAFE_DIVIDE(COUNTIF(reconciliation_status = 'order_pending'), COUNT(*)), 0.02 FROM facts
UNION ALL
-- Corrected item files legitimately create some mismatches, so only a systematic problem blocks.
SELECT 'reconciliation_mismatch_share', 'blocking',
  IFNULL(SAFE_DIVIDE(COUNTIF(reconciliation_status = 'mismatch'), COUNTIF(reconciliation_status IN ('matched', 'mismatch'))), 0), 0.10
FROM facts
UNION ALL
SELECT 'freshness_minutes', 'warning',
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(updated_at), MINUTE), 60 FROM orders
UNION ALL
SELECT 'one_current_row_per_customer', 'warning', COUNT(*), 0 FROM (
  SELECT customer_token FROM `{{ params.project }}.curated.dim_customer` WHERE is_current
  GROUP BY customer_token HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'volume_days_below_half_of_median', 'warning',
  COUNTIF(orders < median_orders * 0.5), 0 FROM daily CROSS JOIN typical;

INSERT INTO `{{ params.project }}.ops.dq_results`
  (run_id, dataset, check_name, severity, observed, threshold, passed, checked_at)
SELECT '{{ params.run_id }}', 'orders', check_name, severity, CAST(IFNULL(observed, 0) AS FLOAT64),
  CAST(threshold AS FLOAT64), IFNULL(observed, 0) <= threshold, CURRENT_TIMESTAMP()
FROM results;

IF EXISTS (SELECT 1 FROM results WHERE severity = 'blocking' AND IFNULL(observed, 0) > threshold) THEN
  RAISE USING MESSAGE = (
    SELECT CONCAT('Data quality gate failed: ',
      STRING_AGG(FORMAT('%s observed %g, limit %g', check_name, CAST(observed AS FLOAT64), CAST(threshold AS FLOAT64)), '; '))
    FROM results WHERE severity = 'blocking' AND IFNULL(observed, 0) > threshold);
END IF;
