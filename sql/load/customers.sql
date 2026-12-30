-- SCD2 load of one customer snapshot. History is kept for region, segment and consent.
-- A first version is valid from 1900 so that earlier orders still find it.

BEGIN TRANSACTION;

-- 1. Inferred members are completed in place when their snapshot arrives.
UPDATE `{{ params.project }}.curated.dim_customer` d
SET region = s.region, segment = s.segment, marketing_consent = s.marketing_consent,
    is_inferred = FALSE, source_date = s.snapshot_date, source_run_id = '{{ params.run_id }}'
FROM `{{ params.project }}.staging.customers_{{ params.suffix }}` s
WHERE d.customer_token = s.customer_token AND d.is_inferred;

-- 2. Close versions whose tracked attributes changed. Older snapshots never override newer ones.
UPDATE `{{ params.project }}.curated.dim_customer` d
SET valid_to = TIMESTAMP(s.snapshot_date), is_current = FALSE
FROM `{{ params.project }}.staging.customers_{{ params.suffix }}` s
WHERE d.customer_token = s.customer_token AND d.is_current AND s.snapshot_date > d.source_date
  AND (d.region != s.region OR d.segment != s.segment OR d.marketing_consent != s.marketing_consent);

-- 3. New versions, and customers seen for the first time.
INSERT INTO `{{ params.project }}.curated.dim_customer`
  (customer_token, region, segment, marketing_consent, is_inferred, valid_from, valid_to, is_current, source_date, source_run_id)
SELECT
  s.customer_token, s.region, s.segment, s.marketing_consent, FALSE,
  IF(h.customer_token IS NULL, TIMESTAMP('1900-01-01'), TIMESTAMP(s.snapshot_date)),
  TIMESTAMP('9999-12-31'), TRUE, s.snapshot_date, '{{ params.run_id }}'
FROM `{{ params.project }}.staging.customers_{{ params.suffix }}` s
LEFT JOIN (SELECT DISTINCT customer_token FROM `{{ params.project }}.curated.dim_customer`) h USING (customer_token)
WHERE NOT EXISTS (
  SELECT 1 FROM `{{ params.project }}.curated.dim_customer` c
  WHERE c.customer_token = s.customer_token AND c.is_current
);

COMMIT TRANSACTION;

-- Additive schema drift (for example loyalty_tier) flows through without a code change.
FOR added IN (
  SELECT column_name
  FROM `{{ params.project }}.staging.INFORMATION_SCHEMA.COLUMNS`
  WHERE table_name = 'customers_{{ params.suffix }}'
    AND column_name NOT IN ('customer_token', 'region', 'segment', 'marketing_consent', 'updated_at', 'snapshot_date')
    AND REGEXP_CONTAINS(column_name, r'^[A-Za-z_][A-Za-z0-9_]*$')
) DO
  EXECUTE IMMEDIATE FORMAT(
    "ALTER TABLE `{{ params.project }}.curated.dim_customer` ADD COLUMN IF NOT EXISTS %s STRING OPTIONS (description = 'Added by source schema drift [internal]')",
    added.column_name);
  EXECUTE IMMEDIATE FORMAT(
    "UPDATE `{{ params.project }}.curated.dim_customer` d SET %s = CAST(s.%s AS STRING) FROM `{{ params.project }}.staging.customers_{{ params.suffix }}` s WHERE d.customer_token = s.customer_token AND d.is_current",
    added.column_name, added.column_name);
END FOR;

-- Contact details go to the restricted vault only; the staging copy is removed.
MERGE `{{ params.project }}.pii_vault.customer` t
USING `{{ params.project }}.pii_vault.customer_stg_{{ params.suffix }}` s
ON t.customer_id = s.customer_id
WHEN MATCHED AND (t.updated_at IS NULL OR s.updated_at >= t.updated_at) THEN UPDATE SET
  customer_token = s.customer_token, name = s.name, email = s.email, phone = s.phone,
  address = s.address, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT (customer_id, customer_token, name, email, phone, address, updated_at)
  VALUES (s.customer_id, s.customer_token, s.name, s.email, s.phone, s.address, s.updated_at);

DROP TABLE `{{ params.project }}.pii_vault.customer_stg_{{ params.suffix }}`;
