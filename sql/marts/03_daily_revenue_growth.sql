-- Query 3: day-over-day revenue growth. A calendar keeps days without orders as zero,
-- so growth is always against the previous day, not the previous day that had sales.
CREATE OR REPLACE TABLE `{{ params.project }}.marts.daily_revenue_growth` (
  order_date DATE OPTIONS (description = 'Calendar date [internal]'),
  revenue_usd NUMERIC OPTIONS (description = 'Completed revenue in USD, 0 if no orders [confidential]'),
  previous_revenue_usd NUMERIC OPTIONS (description = 'Revenue of the previous calendar day [confidential]'),
  growth_pct NUMERIC OPTIONS (description = 'Percent change, empty when the previous day is 0 [confidential]')
)
OPTIONS (
  description = 'Daily revenue growth. Grain: calendar date. Rebuilt each run.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
)
AS
WITH revenue AS (
  SELECT order_date, SUM(order_total_usd) AS revenue_usd
  FROM `{{ params.project }}.curated.fact_orders`
  WHERE order_status = 'completed'
  GROUP BY order_date
),
calendar AS (
  SELECT day AS order_date
  FROM (SELECT MIN(order_date) AS first_day, MAX(order_date) AS last_day FROM `{{ params.project }}.curated.fact_orders`),
    UNNEST(GENERATE_DATE_ARRAY(first_day, last_day)) AS day
),
filled AS (
  SELECT c.order_date, IFNULL(r.revenue_usd, 0) AS revenue_usd
  FROM calendar c LEFT JOIN revenue r USING (order_date)
)
SELECT order_date, revenue_usd, LAG(revenue_usd) OVER (ORDER BY order_date),
  ROUND(SAFE_DIVIDE(revenue_usd - LAG(revenue_usd) OVER (ORDER BY order_date), LAG(revenue_usd) OVER (ORDER BY order_date)) * 100, 2)
FROM filled;
