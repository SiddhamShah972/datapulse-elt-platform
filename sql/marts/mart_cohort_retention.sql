-- Monthly cohort retention: of customers whose first purchase was in month M,
-- what share purchased again N months later.
WITH activity AS (
    SELECT DISTINCT customer_id, CAST(date_trunc('month', order_date) AS DATE) AS activity_month
    FROM {{ ref('fct_orders') }}
    WHERE is_revenue
),
cohorts AS (
    SELECT customer_id, min(activity_month) AS cohort_month
    FROM activity
    GROUP BY customer_id
),
cohort_size AS (
    SELECT cohort_month, count(*) AS cohort_customers FROM cohorts GROUP BY cohort_month
)
SELECT
    c.cohort_month,
    date_diff('month', c.cohort_month, a.activity_month)   AS months_since_first_order,
    s.cohort_customers,
    count(DISTINCT a.customer_id)                          AS active_customers,
    round(count(DISTINCT a.customer_id) / s.cohort_customers, 4) AS retention_rate
FROM cohorts c
JOIN activity a     ON a.customer_id = c.customer_id
JOIN cohort_size s  ON s.cohort_month = c.cohort_month
GROUP BY c.cohort_month, months_since_first_order, s.cohort_customers
