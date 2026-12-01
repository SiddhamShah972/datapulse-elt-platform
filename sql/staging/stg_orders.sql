-- Order headers from the order-management system.
SELECT
    order_id,
    customer_id,
    order_ts,
    CAST(order_ts AS DATE)                                            AS order_date,
    status,
    currency,
    coalesce(subtotal, 0)                                             AS subtotal,
    coalesce(discount_amount, 0)                                      AS discount_amount,
    coalesce(shipping_amount, 0)                                      AS shipping_amount,
    coalesce(subtotal, 0) - coalesce(discount_amount, 0)
        + coalesce(shipping_amount, 0)                                AS total_amount,
    status IN ('completed', 'shipped')                                AS is_revenue,
    updated_at
FROM {{ source('raw', 'orders') }}
