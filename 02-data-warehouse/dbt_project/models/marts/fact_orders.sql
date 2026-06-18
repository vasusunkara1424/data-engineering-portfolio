-- Mart model: fact_orders
-- Final fact table joining staging with dimension surrogate keys
{{ config(
    materialized='incremental',
    unique_key='order_line_id',
    on_schema_change='sync_all_columns'
) }}

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
    {% if is_incremental() %}
    WHERE _loaded_at > (SELECT MAX(etl_loaded_at) FROM {{ this }})
    {% endif %}
),

dim_customers AS (
    SELECT customer_sk, customer_id
    FROM {{ ref('dim_customers') }}
    WHERE is_current = TRUE
),

dim_products AS (
    SELECT product_sk, product_id
    FROM {{ ref('dim_products') }}
),

dim_dates AS (
    SELECT date_key, full_date
    FROM {{ ref('dim_dates') }}
),

dim_geography AS (
    SELECT geography_sk, postal_code
    FROM {{ ref('dim_geography') }}
),

final AS (
    SELECT
        o.order_id,
        o.order_line_id,
        d.date_key,
        c.customer_sk,
        p.product_sk,
        g.geography_sk,
        o.order_status,
        o.shipping_method,
        o.quantity,
        o.unit_price,
        o.unit_cost,
        o.discount_amount,
        ROUND(o.quantity * o.unit_price, 2)                              AS gross_revenue,
        ROUND(o.quantity * o.unit_price - o.discount_amount, 2)          AS net_revenue,
        ROUND(o.quantity * (o.unit_price - o.unit_cost), 2)              AS gross_profit,
        CURRENT_TIMESTAMP                                                  AS etl_loaded_at
    FROM orders o
    LEFT JOIN dim_customers  c ON o.customer_id  = c.customer_id
    LEFT JOIN dim_products   p ON o.product_id   = p.product_id
    LEFT JOIN dim_dates      d ON o.order_date   = d.full_date
    LEFT JOIN dim_geography  g ON o.postal_code  = g.postal_code
)

SELECT * FROM final
