-- Payment attempts from the billing provider.
SELECT
    payment_id,
    order_id,
    amount,
    currency,
    method,
    status,
    paid_at,
    CAST(paid_at AS DATE) AS paid_date,
    updated_at
FROM {{ source('raw', 'payments') }}
