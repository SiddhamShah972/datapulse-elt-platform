-- Daily FX rates to USD, plus an identity rate for USD itself.
SELECT CAST(rate_date AS DATE) AS rate_date, currency, rate_to_usd
FROM {{ source('raw', 'fx_rates') }}
UNION ALL
SELECT DISTINCT CAST(rate_date AS DATE), 'USD', 1.0
FROM {{ source('raw', 'fx_rates') }}
