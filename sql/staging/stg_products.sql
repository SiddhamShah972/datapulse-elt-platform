-- Product catalogue from the ERP CSV export.
SELECT
    sku,
    product_name,
    category,
    list_price_usd,
    unit_cost                    AS unit_cost_usd,
    coalesce(active, TRUE)       AS is_active,
    CAST(last_modified AS DATE)  AS last_modified_date
FROM {{ source('raw', 'products') }}
