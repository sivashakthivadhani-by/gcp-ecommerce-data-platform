-- Incremental, idempotent load of order lines, followed by inferred products.

DECLARE days ARRAY<DATE> DEFAULT (
  SELECT ARRAY_AGG(DISTINCT order_date IGNORE NULLS) FROM `{{ params.project }}.staging.order_lines_{{ params.suffix }}`
);

MERGE `{{ params.project }}.curated.fact_order_lines` t
USING (
  SELECT order_id, item_id, product_id, CAST(quantity AS INT64) AS quantity, unit_price, line_total,
         line_total_usd, order_date, updated_at, processing_run_id
  FROM `{{ params.project }}.staging.order_lines_{{ params.suffix }}`
) s
ON t.order_date IN UNNEST(days) AND t.order_date = s.order_date
  AND t.order_id = s.order_id AND t.item_id = s.item_id
WHEN MATCHED AND s.updated_at >= t.updated_at AND (
  s.updated_at > t.updated_at OR IFNULL(s.line_total_usd, -1) != IFNULL(t.line_total_usd, -1)
) THEN UPDATE SET
  product_id = s.product_id, quantity = s.quantity, unit_price = s.unit_price, line_total = s.line_total,
  line_total_usd = s.line_total_usd, updated_at = s.updated_at, processing_run_id = s.processing_run_id
WHEN NOT MATCHED THEN INSERT ROW;

INSERT INTO `{{ params.project }}.curated.dim_product`
  (product_id, product_name, category, list_price, is_inferred, valid_from, valid_to, is_current, source_date, source_run_id)
SELECT DISTINCT s.product_id, CAST(NULL AS STRING), 'UNKNOWN', CAST(NULL AS NUMERIC), TRUE,
  TIMESTAMP('1900-01-01'), TIMESTAMP('9999-12-31'), TRUE, DATE '1900-01-01', '{{ params.run_id }}'
FROM `{{ params.project }}.staging.order_lines_{{ params.suffix }}` s
LEFT JOIN `{{ params.project }}.curated.dim_product` d USING (product_id)
WHERE d.product_id IS NULL;
