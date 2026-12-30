-- Query 8: marketing audience. A view, so consent is evaluated at the time of use. No raw PII.
CREATE OR REPLACE VIEW `{{ params.project }}.marts.marketing_audience` (
  customer_token OPTIONS (description = 'Customer token [confidential]'),
  region OPTIONS (description = 'Current region [internal]'),
  segment OPTIONS (description = 'Current segment [internal]')
)
OPTIONS (
  description = 'Customers who consent to marketing right now. Grain: customer.',
  labels = [('owner', 'data-engineering'), ('classification', 'confidential')]
)
AS
SELECT customer_token, region, segment
FROM `{{ params.project }}.curated.dim_customer`
WHERE is_current AND marketing_consent = 'Y' AND NOT is_inferred;
