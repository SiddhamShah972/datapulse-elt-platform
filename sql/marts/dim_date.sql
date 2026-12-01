-- Calendar dimension covering the full order history up to the run's business date.
WITH bounds AS (
    SELECT coalesce(min(order_date), DATE '2025-01-01') AS first_day,
           CAST({{ var('as_of_date') }} AS DATE)          AS last_day
    FROM {{ ref('stg_orders') }}
),
days AS (
    SELECT CAST(unnest(generate_series(first_day, last_day, INTERVAL 1 DAY)) AS DATE) AS date_day
    FROM bounds
)
SELECT
    date_day,
    year(date_day)                       AS year,
    quarter(date_day)                    AS quarter,
    month(date_day)                      AS month,
    strftime(date_day, '%Y-%m')          AS year_month,
    CAST(date_trunc('month', date_day) AS DATE) AS month_start,
    weekofyear(date_day)                 AS iso_week,
    dayname(date_day)                    AS day_name,
    isodow(date_day) IN (6, 7)           AS is_weekend
FROM days
