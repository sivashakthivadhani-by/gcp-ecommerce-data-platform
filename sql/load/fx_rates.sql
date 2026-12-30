MERGE `{{ params.project }}.curated.fx_rates` t
USING `{{ params.project }}.staging.fx_rates_{{ params.suffix }}` s
ON t.date = s.date AND t.currency = s.currency
WHEN MATCHED THEN UPDATE SET rate_to_usd = s.rate_to_usd
WHEN NOT MATCHED THEN INSERT (date, currency, rate_to_usd) VALUES (s.date, s.currency, s.rate_to_usd);
