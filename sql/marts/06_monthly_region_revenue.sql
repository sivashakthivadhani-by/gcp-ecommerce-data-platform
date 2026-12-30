-- Query 6: monthly revenue by the region at the time of each order, next to the current region.
CREATE OR REPLACE TABLE `{{ params.project }}.marts.monthly_region_revenue` (
  month DATE OPTIONS (description = 'First day of the month [internal]'),
  region STRING OPTIONS (description = 'Region [internal]'),
  revenue_usd_region_at_order NUMERIC OPTIONS (description = 'By region when the order was placed [confidential]'),
  revenue_usd_current_region NUMERIC OPTIONS (description = 'By the region the customer is in now [confidential]')
)
OPTIONS (
  description = 'Point-in-time against current region revenue. Grain: month, region. Rebuilt each run.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
)
AS
WITH completed AS (
  SELECT DATE_TRUNC(order_date, MONTH) AS month, customer_token, created_at, order_total_usd
  FROM `{{ params.project }}.curated.fact_orders`
  WHERE order_status = 'completed'
),
at_order AS (
  SELECT month, c.region, SUM(order_total_usd) AS revenue
  FROM completed o
  JOIN `{{ params.project }}.curated.dim_customer` c
    ON c.customer_token = o.customer_token AND o.created_at >= c.valid_from AND o.created_at < c.valid_to
  GROUP BY month, region
),
current_region AS (
  SELECT month, c.region, SUM(order_total_usd) AS revenue
  FROM completed o
  JOIN `{{ params.project }}.curated.dim_customer` c ON c.customer_token = o.customer_token AND c.is_current
  GROUP BY month, region
)
SELECT month, region, IFNULL(a.revenue, 0), IFNULL(n.revenue, 0)
FROM at_order a FULL OUTER JOIN current_region n USING (month, region);
