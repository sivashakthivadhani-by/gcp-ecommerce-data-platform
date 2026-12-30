-- SCD2 load of one catalog snapshot, handled the same way as customers.

BEGIN TRANSACTION;

UPDATE `{{ params.project }}.curated.dim_product` d
SET product_name = s.product_name, category = s.category, list_price = s.list_price,
    is_inferred = FALSE, source_date = s.snapshot_date, source_run_id = '{{ params.run_id }}'
FROM `{{ params.project }}.staging.products_{{ params.suffix }}` s
WHERE d.product_id = s.product_id AND d.is_inferred;

UPDATE `{{ params.project }}.curated.dim_product` d
SET valid_to = TIMESTAMP(s.snapshot_date), is_current = FALSE
FROM `{{ params.project }}.staging.products_{{ params.suffix }}` s
WHERE d.product_id = s.product_id AND d.is_current AND s.snapshot_date > d.source_date
  AND (d.category != s.category OR d.list_price != s.list_price);

INSERT INTO `{{ params.project }}.curated.dim_product`
  (product_id, product_name, category, list_price, is_inferred, valid_from, valid_to, is_current, source_date, source_run_id)
SELECT
  s.product_id, s.product_name, s.category, s.list_price, FALSE,
  IF(h.product_id IS NULL, TIMESTAMP('1900-01-01'), TIMESTAMP(s.snapshot_date)),
  TIMESTAMP('9999-12-31'), TRUE, s.snapshot_date, '{{ params.run_id }}'
FROM `{{ params.project }}.staging.products_{{ params.suffix }}` s
LEFT JOIN (SELECT DISTINCT product_id FROM `{{ params.project }}.curated.dim_product`) h USING (product_id)
WHERE NOT EXISTS (
  SELECT 1 FROM `{{ params.project }}.curated.dim_product` c WHERE c.product_id = s.product_id AND c.is_current
);

COMMIT TRANSACTION;
