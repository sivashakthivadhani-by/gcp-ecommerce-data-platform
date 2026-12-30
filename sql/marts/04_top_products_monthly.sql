-- Query 4: top 10 products by revenue per month. RANK keeps every product tied at a position,
-- so a month can list more than 10 rows.
CREATE OR REPLACE TABLE `{{ params.project }}.marts.top_products_monthly` (
  month DATE OPTIONS (description = 'First day of the month [internal]'),
  revenue_rank INT64 OPTIONS (description = 'Rank by revenue, ties share a rank [internal]'),
  product_id STRING OPTIONS (description = 'Product [internal]'),
  category STRING OPTIONS (description = 'Current category [internal]'),
  revenue_usd NUMERIC OPTIONS (description = 'Completed revenue in USD [confidential]')
)
OPTIONS (
  description = 'Top products per month. Grain: month, product. Rebuilt each run.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
)
AS
WITH revenue AS (
  SELECT DATE_TRUNC(l.order_date, MONTH) AS month, l.product_id, SUM(l.line_total_usd) AS revenue_usd
  FROM `{{ params.project }}.curated.fact_order_lines` l
  JOIN `{{ params.project }}.curated.fact_orders` o USING (order_date, order_id)
  WHERE o.order_status = 'completed'
  GROUP BY month, product_id
),
ranked AS (
  SELECT *, RANK() OVER (PARTITION BY month ORDER BY revenue_usd DESC) AS revenue_rank FROM revenue
)
SELECT r.month, r.revenue_rank, r.product_id, p.category, r.revenue_usd
FROM ranked r
LEFT JOIN `{{ params.project }}.curated.dim_product` p ON p.product_id = r.product_id AND p.is_current
WHERE r.revenue_rank <= 10;
