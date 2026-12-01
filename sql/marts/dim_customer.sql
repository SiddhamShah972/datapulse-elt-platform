-- Customer dimension, SCD Type 2: one row per customer *version* with validity range.
SELECT
    md5(customer_id || '|' || CAST(valid_from AS VARCHAR))     AS customer_sk,
    customer_id,
    trim(coalesce(first_name, '') || ' ' || coalesce(last_name, '')) AS full_name,
    email,
    coalesce(country, 'UNKNOWN')                               AS country,
    city,
    segment,
    acquisition_channel,
    CAST(signup_date AS DATE)                                  AS signup_date,
    valid_from,
    coalesce(valid_to, TIMESTAMPTZ '9999-12-31 00:00:00+00')   AS valid_to,
    is_current
FROM {{ source('snapshots', 'customers_snapshot') }}
