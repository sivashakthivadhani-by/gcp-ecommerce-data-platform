-- Operations view: order status by region. It reads the same curated table as finance,
-- so the two agree once a day is final.
CREATE OR REPLACE VIEW `{{ params.project }}.marts.order_status_by_region` (
  order_date OPTIONS (description = 'UTC order date [internal]'),
  region OPTIONS (description = 'Customer region when ordering [internal]'),
  order_status OPTIONS (description = 'Order status [internal]'),
  orders OPTIONS (description = 'Number of orders [internal]'),
  latest_change OPTIONS (description = 'Most recent update included [internal]')
)
OPTIONS (
  description = 'Order status by region for operations. Grain: date, region, status.',
  labels = [('owner', 'data-engineering'), ('classification', 'internal')]
)
AS
SELECT o.order_date, c.region, o.order_status, COUNT(*), MAX(o.updated_at)
FROM `{{ params.project }}.curated.fact_orders` o
JOIN `{{ params.project }}.curated.dim_customer` c
  ON c.customer_token = o.customer_token AND o.created_at >= c.valid_from AND o.created_at < c.valid_to
GROUP BY o.order_date, c.region, o.order_status;
