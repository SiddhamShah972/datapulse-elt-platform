-- Customer lifetime value with RFM (recency / frequency / monetary) segmentation,
-- used by CRM and retention teams to target campaigns.
WITH orders AS (
    SELECT
        customer_id,
        min(order_date)               AS first_order_date,
        max(order_date)               AS last_order_date,
        count(*)                      AS total_orders,
        sum(net_sales_usd)            AS lifetime_value_usd,
        sum(gross_margin_usd)         AS lifetime_margin_usd
    FROM {{ ref('fct_orders') }}
    WHERE is_revenue
    GROUP BY customer_id
),
scored AS (
    SELECT
        o.*,
        CAST({{ var('as_of_date') }} AS DATE) - o.last_order_date            AS days_since_last_order,
        ntile(5) OVER (ORDER BY o.last_order_date)                           AS r_score,
        ntile(5) OVER (ORDER BY o.total_orders)                              AS f_score,
        ntile(5) OVER (ORDER BY o.lifetime_value_usd)                        AS m_score
    FROM orders o
)
SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.country,
    c.segment,
    c.acquisition_channel,
    c.signup_date,
    s.first_order_date,
    s.last_order_date,
    coalesce(s.total_orders, 0)                               AS total_orders,
    round(coalesce(s.lifetime_value_usd, 0), 2)               AS lifetime_value_usd,
    round(coalesce(s.lifetime_margin_usd, 0), 2)              AS lifetime_margin_usd,
    round(s.lifetime_value_usd / nullif(s.total_orders, 0), 2) AS avg_order_value_usd,
    s.days_since_last_order,
    s.r_score, s.f_score, s.m_score,
    CASE
        WHEN s.customer_id IS NULL                     THEN 'No Purchase'
        WHEN s.r_score >= 4 AND s.f_score >= 4         THEN 'Champions'
        WHEN s.r_score >= 4 AND s.total_orders = 1     THEN 'New'
        WHEN s.f_score >= 4                            THEN 'Loyal'
        WHEN s.r_score <= 2 AND s.f_score >= 3         THEN 'At Risk'
        WHEN s.r_score <= 2                            THEN 'Hibernating'
        ELSE 'Potential Loyalist'
    END                                                       AS rfm_segment
FROM {{ ref('dim_customer') }} c
LEFT JOIN scored s ON s.customer_id = c.customer_id
WHERE c.is_current
