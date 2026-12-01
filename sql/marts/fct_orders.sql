-- Order fact: one row per order with USD amounts, payment status and the customer's
-- segment *at the time of the order* (point-in-time join to the SCD2 dimension).
WITH lines AS (
    SELECT order_id, count(*) AS line_count, sum(quantity) AS units, sum(line_cost_usd) AS cost_usd
    FROM {{ ref('fct_order_lines') }}
    GROUP BY order_id
),
pay AS (
    SELECT
        order_id,
        sum(amount) FILTER (WHERE status = 'succeeded')   AS paid_amount,
        max(paid_at) FILTER (WHERE status = 'succeeded')  AS last_payment_at,
        count(*) FILTER (WHERE status = 'failed')         AS failed_payment_attempts
    FROM {{ ref('stg_payments') }}
    GROUP BY order_id
),
base AS (
    SELECT
        o.*,
        fx.rate_to_usd,
        coalesce(pay.paid_amount, 0)                   AS paid_amount,
        pay.last_payment_at,
        coalesce(pay.failed_payment_attempts, 0)       AS failed_payment_attempts,
        lines.line_count,
        lines.units,
        lines.cost_usd
    FROM {{ ref('stg_orders') }} o
    LEFT JOIN {{ ref('stg_fx_rates') }} fx ON fx.rate_date = o.order_date AND fx.currency = o.currency
    LEFT JOIN pay   ON pay.order_id = o.order_id
    LEFT JOIN lines ON lines.order_id = o.order_id
)
SELECT
    b.order_id,
    b.customer_id,
    coalesce(pit.customer_sk, cur.customer_sk)                     AS customer_sk,
    coalesce(pit.segment, cur.segment)                             AS segment_at_order,
    coalesce(cur.country, 'UNKNOWN')                               AS country,
    b.order_ts,
    b.order_date,
    b.order_date + INTERVAL 30 DAY                                 AS due_date,
    b.status,
    b.is_revenue,
    b.currency,
    b.rate_to_usd,
    b.total_amount,
    round(b.total_amount * b.rate_to_usd, 2)                       AS total_usd,
    round((b.subtotal - b.discount_amount) * b.rate_to_usd, 2)     AS net_sales_usd,
    round(b.discount_amount * b.rate_to_usd, 2)                    AS discount_usd,
    round(b.paid_amount * b.rate_to_usd, 2)                        AS paid_usd,
    round(greatest(b.total_amount - b.paid_amount, 0) * b.rate_to_usd, 2) AS balance_usd,
    CASE
        WHEN b.status IN ('cancelled', 'refunded')    THEN 'n/a'
        WHEN b.paid_amount >= b.total_amount - 0.01   THEN 'paid'
        WHEN b.paid_amount > 0                        THEN 'partially_paid'
        ELSE 'unpaid'
    END                                                            AS payment_status,
    b.last_payment_at,
    b.failed_payment_attempts,
    b.line_count,
    b.units,
    b.cost_usd,
    round((b.subtotal - b.discount_amount) * b.rate_to_usd - b.cost_usd, 2) AS gross_margin_usd,
    row_number() OVER (PARTITION BY b.customer_id ORDER BY b.order_ts, b.order_id) = 1 AS is_first_order
FROM base b
LEFT JOIN {{ ref('dim_customer') }} pit
       ON pit.customer_id = b.customer_id AND b.order_ts >= pit.valid_from AND b.order_ts < pit.valid_to
LEFT JOIN {{ ref('dim_customer') }} cur
       ON cur.customer_id = b.customer_id AND cur.is_current
