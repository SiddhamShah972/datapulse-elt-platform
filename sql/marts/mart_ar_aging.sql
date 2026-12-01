-- Accounts-receivable ageing as of the run's business date: what customers owe and
-- how overdue it is. Used by finance / collections every morning.
SELECT
    f.order_id,
    f.customer_id,
    c.full_name,
    c.email,
    f.country,
    f.order_date,
    CAST(f.due_date AS DATE)                                        AS due_date,
    f.payment_status,
    f.total_usd,
    f.paid_usd,
    f.balance_usd,
    CAST({{ var('as_of_date') }} AS DATE) - CAST(f.due_date AS DATE) AS days_overdue,
    CASE
        WHEN CAST({{ var('as_of_date') }} AS DATE) <= CAST(f.due_date AS DATE)       THEN '0. Not yet due'
        WHEN CAST({{ var('as_of_date') }} AS DATE) - CAST(f.due_date AS DATE) <= 30  THEN '1. 1-30 days'
        WHEN CAST({{ var('as_of_date') }} AS DATE) - CAST(f.due_date AS DATE) <= 60  THEN '2. 31-60 days'
        WHEN CAST({{ var('as_of_date') }} AS DATE) - CAST(f.due_date AS DATE) <= 90  THEN '3. 61-90 days'
        ELSE '4. 90+ days'
    END                                                             AS ageing_bucket
FROM {{ ref('fct_orders') }} f
LEFT JOIN {{ ref('dim_customer') }} c ON c.customer_id = f.customer_id AND c.is_current
WHERE f.is_revenue
  AND f.balance_usd > 0.01
  AND f.order_date <= CAST({{ var('as_of_date') }} AS DATE)
