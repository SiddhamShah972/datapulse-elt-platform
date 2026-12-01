-- Daily revenue KPIs by country: the finance team's daily dashboard table.
SELECT
    order_date,
    country,
    count(*) FILTER (WHERE is_revenue)                               AS orders,
    count(DISTINCT customer_id) FILTER (WHERE is_revenue)            AS active_customers,
    count(*) FILTER (WHERE is_first_order AND status <> 'cancelled') AS new_customers,
    round(coalesce(sum(total_usd) FILTER (WHERE status <> 'cancelled'), 0), 2) AS gross_bookings_usd,
    round(coalesce(sum(net_sales_usd) FILTER (WHERE is_revenue), 0), 2)       AS net_revenue_usd,
    round(coalesce(sum(total_usd) FILTER (WHERE status = 'refunded'), 0), 2)   AS refunds_usd,
    round(coalesce(sum(discount_usd) FILTER (WHERE is_revenue), 0), 2)        AS discounts_usd,
    round(coalesce(sum(gross_margin_usd) FILTER (WHERE is_revenue), 0), 2)    AS gross_margin_usd,
    round(avg(total_usd) FILTER (WHERE is_revenue), 2)                        AS avg_order_value_usd,
    count(*) FILTER (WHERE status = 'cancelled')                              AS cancelled_orders
FROM {{ ref('fct_orders') }}
GROUP BY order_date, country
