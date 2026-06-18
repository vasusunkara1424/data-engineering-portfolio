-- ============================================================
-- Executive KPI Dashboard SQL
-- Roles: BI Engineer, Business Intelligence Engineer
-- ============================================================

-- Monthly KPI Summary
WITH current_month AS (
    SELECT
        SUM(total)                      AS revenue,
        COUNT(DISTINCT order_id)        AS orders,
        COUNT(DISTINCT customer_id)     AS customers,
        AVG(total)                      AS aov
    FROM oltp.orders
    WHERE ordered_at >= DATE_TRUNC('month', CURRENT_DATE)
      AND status NOT IN ('CANCELLED', 'REFUNDED')
),
prev_month AS (
    SELECT
        SUM(total)                      AS revenue,
        COUNT(DISTINCT order_id)        AS orders,
        COUNT(DISTINCT customer_id)     AS customers,
        AVG(total)                      AS aov
    FROM oltp.orders
    WHERE ordered_at >= DATE_TRUNC('month', CURRENT_DATE - INTERVAL '1 month')
      AND ordered_at <  DATE_TRUNC('month', CURRENT_DATE)
      AND status NOT IN ('CANCELLED', 'REFUNDED')
)
SELECT
    TO_CHAR(CURRENT_DATE, 'YYYY-MM')               AS report_month,
    ROUND(cm.revenue, 2)                           AS mtd_revenue,
    ROUND(pm.revenue, 2)                           AS prev_month_revenue,
    ROUND((cm.revenue - pm.revenue) / NULLIF(pm.revenue, 0) * 100, 1)
                                                   AS revenue_mom_pct,
    cm.orders                                      AS mtd_orders,
    cm.customers                                   AS mtd_unique_customers,
    ROUND(cm.aov, 2)                               AS avg_order_value,
    -- New vs returning customers
    (SELECT COUNT(DISTINCT customer_id) FROM oltp.orders
     WHERE ordered_at >= DATE_TRUNC('month', CURRENT_DATE)
       AND status NOT IN ('CANCELLED','REFUNDED')
       AND customer_id NOT IN (
           SELECT DISTINCT customer_id FROM oltp.orders
           WHERE ordered_at < DATE_TRUNC('month', CURRENT_DATE)
       )
    )                                              AS new_customers
FROM current_month cm, prev_month pm;
