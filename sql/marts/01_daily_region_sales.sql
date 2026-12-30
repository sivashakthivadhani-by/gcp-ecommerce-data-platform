-- Query 1: daily completed orders and USD revenue by region (region at the time of the order).
CREATE OR REPLACE TABLE `{{ params.project }}.marts.daily_region_sales` (
  order_date DATE OPTIONS (description = 'UTC order date [internal]'),
  region STRING OPTIONS (description = 'Customer region when ordering [internal]'),
  completed_orders INT64 OPTIONS (description = 'Completed orders [internal]'),
  revenue_usd NUMERIC OPTIONS (description = 'Revenue in USD, orders without a rate excluded [confidential]'),
  orders_missing_fx INT64 OPTIONS (description = 'Completed orders awaiting an FX rate [internal]'),
  source_run_ids STRING OPTIONS (description = 'Extraction runs behind the row, for lineage [internal]')
)
PARTITION BY order_date
OPTIONS (
  description = 'Daily completed orders and revenue by region. Grain: date, region. Rebuilt each run.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
)
AS
SELECT o.order_date, c.region, COUNT(*), IFNULL(SUM(o.order_total_usd), 0),
  COUNTIF(o.order_total_usd IS NULL), STRING_AGG(DISTINCT o.source_run_id, ',' LIMIT 50)
FROM `{{ params.project }}.curated.fact_orders` o
JOIN `{{ params.project }}.curated.dim_customer` c
  ON c.customer_token = o.customer_token AND o.created_at >= c.valid_from AND o.created_at < c.valid_to
WHERE o.order_status = 'completed'
GROUP BY o.order_date, c.region;
