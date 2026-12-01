-- Product dimension with list margin.
SELECT
    sku,
    product_name,
    category,
    list_price_usd,
    unit_cost_usd,
    round(list_price_usd - unit_cost_usd, 2)                            AS list_margin_usd,
    round((list_price_usd - unit_cost_usd) / nullif(list_price_usd, 0), 4) AS list_margin_pct,
    is_active
FROM {{ ref('stg_products') }}
