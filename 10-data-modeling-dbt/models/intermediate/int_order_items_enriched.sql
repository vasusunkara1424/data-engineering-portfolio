-- Intermediate: Enrich order items with product and customer data
-- Grain: one row per order line item
-- Roles: Data Modeling Engineer, Analytics Engineer
{{ config(materialized='ephemeral') }}

WITH order_items AS (
    SELECT * FROM {{ ref('stg_order_items') }}
),

orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),

products AS (
    SELECT * FROM {{ ref('stg_products') }}
),

enriched AS (
    SELECT
        -- Keys
        oi.item_id,
        oi.order_id,
        oi.product_id,
        o.customer_id,

        -- Order context
        o.ordered_at,
        o.ordered_at::DATE                          AS order_date,
        DATE_TRUNC('month', o.ordered_at)           AS order_month,
        DATE_TRUNC('week',  o.ordered_at)           AS order_week,
        EXTRACT(DOW FROM o.ordered_at)::INT         AS day_of_week,
        o.status                                    AS order_status,

        -- Customer context
        c.full_name                                 AS customer_name,
        c.email                                     AS customer_email,

        -- Product context
        p.name                                      AS product_name,
        p.category                                  AS product_category,
        p.brand,
        p.unit_cost,

        -- Measures
        oi.quantity,
        oi.unit_price,
        oi.discount_pct,
        oi.line_total,
        ROUND(oi.quantity * p.unit_cost, 2)         AS line_cost,
        ROUND(oi.line_total - oi.quantity * p.unit_cost, 2) AS gross_profit,
        ROUND(
            CASE WHEN oi.line_total > 0
                 THEN (oi.line_total - oi.quantity * p.unit_cost) / oi.line_total * 100
                 ELSE 0
            END, 2
        )                                           AS margin_pct

    FROM order_items oi
    JOIN orders   o ON oi.order_id   = o.order_id
    JOIN customers c ON o.customer_id = c.customer_id
    JOIN products  p ON oi.product_id = p.product_id
    WHERE o.status NOT IN ('CANCELLED', 'REFUNDED')
)

SELECT * FROM enriched
