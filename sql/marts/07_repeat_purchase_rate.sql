-- Query 7: 30-day rolling repeat-purchase rate by segment. For each day: of the customers who
-- ordered in the 30 days ending that day, the share who ordered at least twice.
CREATE OR REPLACE TABLE `{{ params.project }}.marts.repeat_purchase_rate_30d` (
  window_end DATE OPTIONS (description = 'Last day of the 30-day window [internal]'),
  segment STRING OPTIONS (description = 'Current customer segment [internal]'),
  buyers INT64 OPTIONS (description = 'Customers with at least one order [internal]'),
  repeat_buyers INT64 OPTIONS (description = 'Customers with two or more orders [internal]'),
  repeat_purchase_rate FLOAT64 OPTIONS (description = 'repeat_buyers / buyers [internal]')
)
OPTIONS (
  description = 'Rolling repeat-purchase rate. Grain: day, segment. Rebuilt each run.',
  labels = [('owner', 'data-engineering'), ('classification', 'internal')]
)
AS
WITH per_day AS (
  SELECT order_date, customer_token, COUNT(*) AS orders
  FROM `{{ params.project }}.curated.fact_orders`
  WHERE order_status != 'cancelled'
    AND order_date > DATE_SUB(DATE '{{ params.run_date }}', INTERVAL 59 DAY)
  GROUP BY order_date, customer_token
),
windows AS (
  SELECT day AS window_end
  FROM UNNEST(GENERATE_DATE_ARRAY(DATE_SUB(DATE '{{ params.run_date }}', INTERVAL 29 DAY), DATE '{{ params.run_date }}')) AS day
),
per_customer AS (
  SELECT w.window_end, p.customer_token, SUM(p.orders) AS orders
  FROM windows w
  JOIN per_day p ON p.order_date BETWEEN DATE_SUB(w.window_end, INTERVAL 29 DAY) AND w.window_end
  GROUP BY w.window_end, p.customer_token
)
SELECT window_end, c.segment, COUNT(*), COUNTIF(orders >= 2), SAFE_DIVIDE(COUNTIF(orders >= 2), COUNT(*))
FROM per_customer p
JOIN `{{ params.project }}.curated.dim_customer` c ON c.customer_token = p.customer_token AND c.is_current
GROUP BY window_end, segment;
