-- Order line items (flattened from the nested `items` array in the orders API).
SELECT
    order_id,
    line_number,
    sku,
    quantity,
    unit_price,
    round(quantity * unit_price, 2) AS line_amount
FROM {{ source('raw', 'order_items') }}
