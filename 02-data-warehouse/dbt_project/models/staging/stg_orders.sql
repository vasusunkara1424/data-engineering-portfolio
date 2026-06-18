-- Staging model: stg_orders
-- Lightly cleans raw orders from source system
{{ config(materialized='view') }}

WITH source AS (
    SELECT * FROM {{ source('raw', 'orders') }}
),

cleaned AS (
    SELECT
        TRIM(order_id)                              AS order_id,
        TRIM(order_line_id)                         AS order_line_id,
        TRIM(customer_id)                           AS customer_id,
        TRIM(product_id)                            AS product_id,
        TRIM(UPPER(order_status))                   AS order_status,
        TRIM(shipping_method)                       AS shipping_method,
        postal_code,
        TRY_CAST(quantity AS INTEGER)               AS quantity,
        TRY_CAST(unit_price AS NUMERIC(12,2))       AS unit_price,
        TRY_CAST(unit_cost AS NUMERIC(12,2))        AS unit_cost,
        TRY_CAST(discount_amount AS NUMERIC(12,2))  AS discount_amount,
        TO_DATE(order_date, 'YYYY-MM-DD')           AS order_date,
        CURRENT_TIMESTAMP                           AS _loaded_at
    FROM source
    WHERE order_id IS NOT NULL
      AND customer_id IS NOT NULL
      AND product_id IS NOT NULL
      AND quantity > 0
      AND unit_price > 0
)

SELECT * FROM cleaned
