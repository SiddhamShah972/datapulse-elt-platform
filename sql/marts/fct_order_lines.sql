-- Order-line fact: product-level sales in local currency and USD, with cost and margin.
SELECT
    i.order_id,
    i.line_number,
    o.customer_id,
    o.order_date,
    o.status,
    i.sku,
    coalesce(p.category, 'Unknown')                         AS category,
    i.quantity,
    i.unit_price,
    o.currency,
    fx.rate_to_usd,
    i.line_amount,
    round(i.line_amount * fx.rate_to_usd, 2)                AS line_amount_usd,
    round(i.quantity * p.unit_cost_usd, 2)                  AS line_cost_usd,
    round(i.line_amount * fx.rate_to_usd - i.quantity * p.unit_cost_usd, 2) AS line_margin_usd,
    o.is_revenue
FROM {{ ref('stg_order_items') }} i
JOIN {{ ref('stg_orders') }} o        ON o.order_id = i.order_id
LEFT JOIN {{ ref('stg_fx_rates') }} fx ON fx.rate_date = o.order_date AND fx.currency = o.currency
LEFT JOIN {{ ref('stg_products') }} p  ON p.sku = i.sku
