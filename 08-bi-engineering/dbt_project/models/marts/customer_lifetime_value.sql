-- Mart: Customer Lifetime Value (CLV)
-- Roles: BI Engineer, Analytics Engineer
{{ config(materialized='table') }}

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
    WHERE status NOT IN ('CANCELLED', 'REFUNDED')
),

customer_metrics AS (
    SELECT
        customer_id,
        COUNT(DISTINCT order_id)                     AS total_orders,
        SUM(total)                                   AS lifetime_revenue,
        AVG(total)                                   AS avg_order_value,
        MIN(ordered_at)                              AS first_order_at,
        MAX(ordered_at)                              AS last_order_at,
        -- Customer lifespan in days
        EXTRACT(DAY FROM MAX(ordered_at) - MIN(ordered_at)) AS lifespan_days,
        -- Purchase frequency (orders per month)
        COUNT(DISTINCT order_id) /
        NULLIF(EXTRACT(MONTH FROM AGE(MAX(ordered_at), MIN(ordered_at))), 0)
                                                     AS monthly_frequency
    FROM orders
    GROUP BY customer_id
),

clv_model AS (
    SELECT
        c.customer_id,
        c.full_name,
        c.email,
        cm.total_orders,
        ROUND(cm.lifetime_revenue, 2)                AS lifetime_revenue,
        ROUND(cm.avg_order_value, 2)                 AS avg_order_value,
        cm.first_order_at,
        cm.last_order_at,
        cm.lifespan_days,
        ROUND(cm.monthly_frequency, 2)               AS monthly_purchase_freq,
        -- Simple CLV = avg_order_value × frequency_per_year × expected_years
        ROUND(
            cm.avg_order_value
            * COALESCE(cm.monthly_frequency, 1) * 12
            * 3,   -- assume 3-year horizon
        2)                                           AS predicted_3yr_clv,
        CURRENT_DATE - cm.last_order_at::DATE        AS days_since_last_order,
        CASE
            WHEN CURRENT_DATE - cm.last_order_at::DATE <= 30  THEN 'Active'
            WHEN CURRENT_DATE - cm.last_order_at::DATE <= 90  THEN 'Warm'
            WHEN CURRENT_DATE - cm.last_order_at::DATE <= 180 THEN 'Cooling'
            ELSE 'Churned'
        END                                          AS engagement_status,
        CASE
            WHEN cm.lifetime_revenue >= 10000 THEN 'Platinum'
            WHEN cm.lifetime_revenue >= 5000  THEN 'Gold'
            WHEN cm.lifetime_revenue >= 1000  THEN 'Silver'
            ELSE 'Bronze'
        END                                          AS tier
    FROM {{ ref('stg_customers') }} c
    LEFT JOIN customer_metrics cm ON c.customer_id = cm.customer_id
)

SELECT * FROM clv_model
