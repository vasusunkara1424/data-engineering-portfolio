-- ============================================================
-- Advanced SQL Analytics Queries
-- Roles: SQL Developer, Database Engineer, BI Engineer
-- ============================================================

-- 1. RUNNING TOTAL + MOVING AVERAGE (Window Functions)
SELECT
    o.ordered_at::DATE                                       AS order_date,
    COUNT(*)                                                 AS daily_orders,
    SUM(o.total)                                             AS daily_revenue,
    SUM(SUM(o.total)) OVER (ORDER BY o.ordered_at::DATE)     AS running_total,
    ROUND(AVG(SUM(o.total)) OVER (
        ORDER BY o.ordered_at::DATE
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 2)                                                    AS revenue_7d_moving_avg
FROM oltp.orders o
WHERE o.status NOT IN ('CANCELLED', 'REFUNDED')
GROUP BY o.ordered_at::DATE
ORDER BY order_date;


-- 2. CUSTOMER COHORT ANALYSIS (First order month → retention)
WITH first_orders AS (
    SELECT
        customer_id,
        DATE_TRUNC('month', MIN(ordered_at)) AS cohort_month
    FROM oltp.orders
    GROUP BY customer_id
),
order_months AS (
    SELECT
        o.customer_id,
        f.cohort_month,
        DATE_TRUNC('month', o.ordered_at) AS order_month,
        EXTRACT(EPOCH FROM (DATE_TRUNC('month', o.ordered_at) - f.cohort_month))
            / (30 * 86400)              AS month_number
    FROM oltp.orders o
    JOIN first_orders f ON o.customer_id = f.customer_id
)
SELECT
    TO_CHAR(cohort_month, 'YYYY-MM')    AS cohort,
    month_number::INT                   AS months_since_first_order,
    COUNT(DISTINCT customer_id)          AS active_customers
FROM order_months
GROUP BY 1, 2
ORDER BY 1, 2;


-- 3. YEAR-OVER-YEAR REVENUE COMPARISON (LAG function)
WITH monthly_revenue AS (
    SELECT
        DATE_TRUNC('month', ordered_at) AS month,
        EXTRACT(YEAR FROM ordered_at)   AS yr,
        EXTRACT(MONTH FROM ordered_at)  AS mo,
        SUM(total)                      AS revenue
    FROM oltp.orders
    WHERE status NOT IN ('CANCELLED', 'REFUNDED')
    GROUP BY 1, 2, 3
)
SELECT
    TO_CHAR(month, 'YYYY-MM')          AS month,
    ROUND(revenue, 2)                  AS revenue,
    ROUND(LAG(revenue, 12) OVER (ORDER BY month), 2) AS revenue_prev_year,
    ROUND(
        (revenue - LAG(revenue, 12) OVER (ORDER BY month))
        / NULLIF(LAG(revenue, 12) OVER (ORDER BY month), 0) * 100, 2
    )                                  AS yoy_pct_change
FROM monthly_revenue
ORDER BY month;


-- 4. RFM SEGMENTATION (Recency / Frequency / Monetary)
WITH rfm_raw AS (
    SELECT
        customer_id,
        MAX(ordered_at)::DATE                      AS last_order_date,
        CURRENT_DATE - MAX(ordered_at)::DATE       AS recency_days,
        COUNT(DISTINCT order_id)                   AS frequency,
        SUM(total)                                 AS monetary
    FROM oltp.orders
    WHERE status NOT IN ('CANCELLED','REFUNDED')
    GROUP BY customer_id
),
rfm_scores AS (
    SELECT *,
        NTILE(5) OVER (ORDER BY recency_days ASC)  AS r_score,
        NTILE(5) OVER (ORDER BY frequency DESC)    AS f_score,
        NTILE(5) OVER (ORDER BY monetary DESC)     AS m_score
    FROM rfm_raw
)
SELECT
    customer_id,
    recency_days,
    frequency,
    ROUND(monetary, 2)             AS monetary,
    r_score, f_score, m_score,
    r_score + f_score + m_score    AS rfm_total,
    CASE
        WHEN r_score >= 4 AND f_score >= 4 THEN 'Champions'
        WHEN r_score >= 3 AND f_score >= 3 THEN 'Loyal Customers'
        WHEN r_score >= 4 AND f_score <= 2 THEN 'New Customers'
        WHEN r_score <= 2 AND f_score >= 3 THEN 'At Risk'
        WHEN r_score <= 2 AND f_score <= 2 THEN 'Lost'
        ELSE 'Potential Loyalists'
    END                            AS customer_segment
FROM rfm_scores
ORDER BY rfm_total DESC;


-- 5. RECURSIVE CTE — Product Category Hierarchy
WITH RECURSIVE category_tree AS (
    -- Anchor: top-level categories
    SELECT category_id, name, parent_id, 0 AS depth, name::TEXT AS path
    FROM product_categories
    WHERE parent_id IS NULL

    UNION ALL

    -- Recursive: children
    SELECT c.category_id, c.name, c.parent_id, ct.depth + 1,
           ct.path || ' > ' || c.name
    FROM product_categories c
    JOIN category_tree ct ON c.parent_id = ct.category_id
)
SELECT depth, path, category_id, name
FROM category_tree
ORDER BY path;
