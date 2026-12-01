-- Customers from the CRM: one row per customer (latest state).
SELECT
    customer_id,
    first_name,
    last_name,
    trim(coalesce(first_name, '') || ' ' || coalesce(last_name, '')) AS full_name,
    email,
    email IS NOT NULL                                AS has_valid_email,
    phone,
    coalesce(country, 'UNKNOWN')                     AS country,
    city,
    segment,
    acquisition_channel,
    CAST(signup_date AS DATE)                        AS signup_date,
    created_at,
    updated_at
FROM {{ source('raw', 'customers') }}
