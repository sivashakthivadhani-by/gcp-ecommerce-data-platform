-- Query 2: customers with more than five orders in the last 30 days, relative to the run date.
CREATE OR REPLACE TABLE `{{ params.project }}.marts.frequent_customers` (
  run_date DATE OPTIONS (description = 'Date the 30-day window ends [internal]'),
  customer_token STRING OPTIONS (description = 'Customer token [internal]'),
  orders_30d INT64 OPTIONS (description = 'Orders created in the window [internal]'),
  source_run_ids STRING OPTIONS (description = 'Extraction runs behind the row, for lineage [internal]')
)
OPTIONS (
  description = 'Customers with more than 5 orders in 30 days. Grain: customer. Rebuilt each run.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
)
AS
SELECT DATE '{{ params.run_date }}', customer_token, COUNT(*), STRING_AGG(DISTINCT source_run_id, ',' LIMIT 50)
FROM `{{ params.project }}.curated.fact_orders`
WHERE order_date BETWEEN DATE_SUB(DATE '{{ params.run_date }}', INTERVAL 29 DAY) AND DATE '{{ params.run_date }}'
GROUP BY customer_token
HAVING COUNT(*) > 5;
