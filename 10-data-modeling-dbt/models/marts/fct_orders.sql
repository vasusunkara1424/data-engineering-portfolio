-- Mart: fct_orders
-- Grain: one row per order
-- Roles: Data Modeling Engineer, Analytics Engineer
{{ config(
    materialized='incremental',
    unique_key='order_id',
    on_schema_change='append_new_columns'
) }}

WITH order_items AS (
    SELECT * FROM {{ ref('int_order_items_enriched') }}
    {% if is_incremental() %}
    WHERE ordered_at > (SELECT MAX(ordered_at) FROM {{ this }})
    {% endif %}
),

order_summary AS (
    SELECT
        order_id,
        customer_id,
        customer_name,
        customer_email,
        ordered_at,
        order_date,
        order_month,
        order_week,
        day_of_week,
        order_status,

        -- Order-level measures
        COUNT(item_id)                              AS line_items_count,
        SUM(quantity)                               AS total_units,
        SUM(line_total)                             AS gross_revenue,
        SUM(line_cost)                              AS total_cost,
        SUM(gross_profit)                           AS gross_profit,
        ROUND(SUM(gross_profit) / NULLIF(SUM(line_total), 0) * 100, 2)
                                                    AS overall_margin_pct,

        -- Product diversity
        COUNT(DISTINCT product_id)                  AS distinct_products,
        COUNT(DISTINCT product_category)            AS distinct_categories,

        -- Is it a multi-product order?
        COUNT(DISTINCT product_id) > 1              AS is_multi_product,

        -- Order value tier
        CASE
            WHEN SUM(line_total) >= 2000 THEN 'HIGH'
            WHEN SUM(line_total) >= 500  THEN 'MEDIUM'
            ELSE 'LOW'
        END                                         AS order_value_tier,

        CURRENT_TIMESTAMP                           AS dbt_updated_at
    FROM order_items
    GROUP BY 1,2,3,4,5,6,7,8,9,10
)

SELECT * FROM order_summary
