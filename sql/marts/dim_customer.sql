-- Customer dimension, SCD Type 2: one row per customer *version* with validity range.
--
-- Late-arriving / missing customers: orders sometimes reference a customer the CRM
-- has not delivered (yet), or whose CRM record was quarantined. Instead of leaving
-- those orders orphaned (and dropping their revenue from customer-level reports),
-- we add an *inferred member* placeholder row flagged `is_inferred`. When the real
-- customer record arrives, the snapshot creates a proper version and the
-- placeholder disappears on the next build.
WITH tracked AS (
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
        is_current,
        FALSE                                                      AS is_inferred
    FROM {{ source('snapshots', 'customers_snapshot') }}
),
inferred AS (
    SELECT DISTINCT
        md5(o.customer_id || '|inferred')                          AS customer_sk,
        o.customer_id,
        'Unknown customer'                                         AS full_name,
        CAST(NULL AS VARCHAR)                                      AS email,
        'UNKNOWN'                                                  AS country,
        CAST(NULL AS VARCHAR)                                      AS city,
        'Unknown'                                                  AS segment,
        'unknown'                                                  AS acquisition_channel,
        CAST(NULL AS DATE)                                         AS signup_date,
        TIMESTAMPTZ '1900-01-01 00:00:00+00'                       AS valid_from,
        TIMESTAMPTZ '9999-12-31 00:00:00+00'                       AS valid_to,
        TRUE                                                       AS is_current,
        TRUE                                                       AS is_inferred
    FROM {{ ref('stg_orders') }} o
    WHERE NOT EXISTS (SELECT 1 FROM tracked t WHERE t.customer_id = o.customer_id)
)
SELECT * FROM tracked
UNION ALL
SELECT * FROM inferred
