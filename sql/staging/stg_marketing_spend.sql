-- Monthly marketing spend per acquisition channel (Excel/CSV export from the marketing team).
SELECT
    CAST(date_trunc('month', month) AS DATE) AS month,
    channel,
    spend_usd,
    impressions,
    clicks,
    round(clicks / nullif(impressions, 0), 4) AS ctr
FROM {{ source('raw', 'marketing_spend') }}
