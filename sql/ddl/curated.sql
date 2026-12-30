-- Curated layer. Idempotent: safe to run at the start of every pipeline run.
-- Personal data never appears here; customers are identified by token only.

CREATE TABLE IF NOT EXISTS `{{ params.project }}.curated.dim_customer` (
  customer_token STRING NOT NULL OPTIONS (description = 'Keyed HMAC token of the customer [internal]'),
  region STRING OPTIONS (description = 'Region in this version, UNKNOWN while inferred [internal]'),
  segment STRING OPTIONS (description = 'Segment in this version [internal]'),
  marketing_consent STRING OPTIONS (description = 'Y or N in this version [confidential]'),
  is_inferred BOOL OPTIONS (description = 'Seen in orders before any snapshot [internal]'),
  valid_from TIMESTAMP OPTIONS (description = 'Start of validity, inclusive [internal]'),
  valid_to TIMESTAMP OPTIONS (description = 'End of validity, exclusive [internal]'),
  is_current BOOL OPTIONS (description = 'Latest version [internal]'),
  source_date DATE OPTIONS (description = 'Snapshot date that produced the version [internal]'),
  source_run_id STRING OPTIONS (description = 'Pipeline run that wrote the version [internal]')
)
CLUSTER BY customer_token
OPTIONS (
  description = 'SCD2 customer dimension. Grain: one row per customer version. Load: MERGE.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
);

CREATE TABLE IF NOT EXISTS `{{ params.project }}.curated.dim_product` (
  product_id STRING NOT NULL OPTIONS (description = 'Source product identifier [internal]'),
  product_name STRING OPTIONS (description = 'Name, empty while inferred [internal]'),
  category STRING OPTIONS (description = 'Category in this version [internal]'),
  list_price NUMERIC OPTIONS (description = 'List price in USD in this version [internal]'),
  is_inferred BOOL OPTIONS (description = 'Sold before it appeared in the catalog [internal]'),
  valid_from TIMESTAMP OPTIONS (description = 'Start of validity, inclusive [internal]'),
  valid_to TIMESTAMP OPTIONS (description = 'End of validity, exclusive [internal]'),
  is_current BOOL OPTIONS (description = 'Latest version [internal]'),
  source_date DATE OPTIONS (description = 'Catalog date that produced the version [internal]'),
  source_run_id STRING OPTIONS (description = 'Pipeline run that wrote the version [internal]')
)
CLUSTER BY product_id
OPTIONS (
  description = 'SCD2 product dimension. Grain: one row per product version. Load: MERGE.',
  labels = [('owner', 'data-engineering'), ('classification', 'internal')]
);

CREATE TABLE IF NOT EXISTS `{{ params.project }}.curated.fact_orders` (
  order_id STRING NOT NULL OPTIONS (description = 'Source order identifier [internal]'),
  customer_token STRING OPTIONS (description = 'Customer token [internal]'),
  order_status STRING OPTIONS (description = 'placed, completed, cancelled or refunded [internal]'),
  order_total NUMERIC OPTIONS (description = 'Total in order currency [confidential]'),
  currency STRING OPTIONS (description = 'ISO currency code [internal]'),
  fx_rate NUMERIC OPTIONS (description = 'Rate to USD on the order date, empty if missing [internal]'),
  order_total_usd NUMERIC OPTIONS (description = 'Total in USD, empty if the rate is missing [confidential]'),
  created_at TIMESTAMP OPTIONS (description = 'Order creation time [internal]'),
  updated_at TIMESTAMP OPTIONS (description = 'Time of the latest change [internal]'),
  order_date DATE NOT NULL OPTIONS (description = 'UTC date of creation [internal]'),
  source_run_id STRING OPTIONS (description = 'Extraction run that delivered this version [internal]'),
  processing_run_id STRING OPTIONS (description = 'Pipeline run that last changed the row [internal]')
)
PARTITION BY order_date
CLUSTER BY order_status, customer_token
OPTIONS (
  description = 'Orders, latest state. Grain: one row per order. Load: MERGE, newer updated_at wins.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
);

CREATE TABLE IF NOT EXISTS `{{ params.project }}.curated.fact_order_lines` (
  order_id STRING NOT NULL OPTIONS (description = 'Parent order [internal]'),
  item_id STRING NOT NULL OPTIONS (description = 'Line identifier within the order [internal]'),
  product_id STRING OPTIONS (description = 'Product [internal]'),
  quantity INT64 OPTIONS (description = 'Units [internal]'),
  unit_price NUMERIC OPTIONS (description = 'Price per unit in order currency [confidential]'),
  line_total NUMERIC OPTIONS (description = 'quantity * unit_price [confidential]'),
  line_total_usd NUMERIC OPTIONS (description = 'Line total in USD [confidential]'),
  order_date DATE NOT NULL OPTIONS (description = 'UTC date of the order [internal]'),
  updated_at TIMESTAMP OPTIONS (description = 'Source update time [internal]'),
  processing_run_id STRING OPTIONS (description = 'Pipeline run that last changed the row [internal]')
)
PARTITION BY order_date
CLUSTER BY product_id, order_id
OPTIONS (
  description = 'Order lines. Grain: one row per order and item. Load: MERGE, newer updated_at wins.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
);

CREATE TABLE IF NOT EXISTS `{{ params.project }}.curated.reconciliation` (
  order_id STRING NOT NULL OPTIONS (description = 'Order identifier seen in either source [internal]'),
  order_date DATE NOT NULL OPTIONS (description = 'UTC date of the order [internal]'),
  order_total NUMERIC OPTIONS (description = 'Total reported by the Orders API [confidential]'),
  items_total NUMERIC OPTIONS (description = 'Sum of the order lines [confidential]'),
  item_count INT64 OPTIONS (description = 'Number of lines [internal]'),
  reconciliation_status STRING OPTIONS (description = 'matched, mismatch, items_pending or order_pending [internal]'),
  processing_run_id STRING OPTIONS (description = 'Pipeline run that last changed the row [internal]')
)
PARTITION BY order_date
CLUSTER BY reconciliation_status
OPTIONS (
  description = 'Order total against item total. Grain: one row per order id. Load: MERGE.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
);

CREATE TABLE IF NOT EXISTS `{{ params.project }}.curated.fx_rates` (
  date DATE NOT NULL OPTIONS (description = 'Rate date [public]'),
  currency STRING NOT NULL OPTIONS (description = 'ISO currency code [public]'),
  rate_to_usd NUMERIC OPTIONS (description = 'Units of USD per unit of currency [public]')
)
PARTITION BY date
OPTIONS (
  description = 'Daily rates. Grain: one row per date and currency. Load: MERGE.',
  labels = [('owner', 'data-engineering'), ('classification', 'public')]
);
