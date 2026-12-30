-- Query 5: orders whose items do not match order_total, including orders without items and items
-- without an order. Records still inside their arrival grace window are excluded: items for day D
-- are due at 02:00 on D+1 and may be 6 hours late, so the window closes at 08:00 on D+1.
CREATE OR REPLACE VIEW `{{ params.project }}.marts.reconciliation_exceptions` (
  order_id OPTIONS (description = 'Order identifier [internal]'),
  order_date OPTIONS (description = 'UTC order date [internal]'),
  reconciliation_status OPTIONS (description = 'mismatch, items_pending or order_pending [internal]'),
  order_total OPTIONS (description = 'Total from the Orders API [confidential]'),
  items_total OPTIONS (description = 'Sum of lines [confidential]'),
  item_count OPTIONS (description = 'Number of lines [internal]'),
  processing_run_id OPTIONS (description = 'Run that last changed the row, for lineage [internal]')
)
OPTIONS (
  description = 'Reconciliation exceptions past their grace window. Grain: order.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
)
AS
SELECT order_id, order_date, reconciliation_status, order_total, items_total, item_count, processing_run_id
FROM `{{ params.project }}.curated.reconciliation`
WHERE reconciliation_status = 'mismatch'
  OR (reconciliation_status IN ('items_pending', 'order_pending')
      AND CURRENT_TIMESTAMP() > TIMESTAMP_ADD(TIMESTAMP(DATE_ADD(order_date, INTERVAL 1 DAY)), INTERVAL 8 HOUR));
