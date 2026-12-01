-- Marketing efficiency by month and channel: spend vs customers acquired,
-- customer-acquisition cost (CAC) and 90-day revenue of each acquired cohort.
WITH acquired AS (
    SELECT
        c.customer_id,
        c.acquisition_channel                              AS channel,
        CAST(date_trunc('month', c.signup_date) AS DATE)   AS month,
        c.signup_date
    FROM {{ ref('dim_customer') }} c
    WHERE c.is_current
),
early_revenue AS (
    SELECT a.customer_id, sum(f.net_sales_usd) AS revenue_90d
    FROM acquired a
    JOIN {{ ref('fct_orders') }} f
      ON f.customer_id = a.customer_id AND f.is_revenue AND f.order_date < a.signup_date + INTERVAL 90 DAY
    GROUP BY a.customer_id
),
by_channel AS (
    SELECT a.month, a.channel, count(*) AS new_customers, coalesce(sum(r.revenue_90d), 0) AS first_90d_revenue_usd
    FROM acquired a
    LEFT JOIN early_revenue r ON r.customer_id = a.customer_id
    GROUP BY a.month, a.channel
)
SELECT
    s.month,
    s.channel,
    s.spend_usd,
    s.impressions,
    s.clicks,
    s.ctr,
    coalesce(b.new_customers, 0)                                     AS new_customers,
    round(s.spend_usd / nullif(b.new_customers, 0), 2)               AS cac_usd,
    round(coalesce(b.first_90d_revenue_usd, 0), 2)                   AS first_90d_revenue_usd
FROM {{ ref('stg_marketing_spend') }} s
LEFT JOIN by_channel b ON b.month = s.month AND b.channel = s.channel
