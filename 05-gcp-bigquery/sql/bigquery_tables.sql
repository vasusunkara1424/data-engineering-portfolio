-- ============================================================
-- BigQuery DDL — Partitioned & Clustered Tables
-- Roles: GCP Data Engineer, Analytics Engineer
-- ============================================================

-- Raw sales fact (partitioned by order_date, clustered by category + region)
CREATE TABLE IF NOT EXISTS `your_project.analytics.sales_fact`
(
    order_id        STRING    NOT NULL,
    customer_id     STRING    NOT NULL,
    product_id      STRING,
    quantity        INT64,
    unit_price      FLOAT64,
    total_revenue   FLOAT64,
    order_date      DATE,
    category        STRING,
    region          STRING,
    etl_loaded_at   TIMESTAMP
)
PARTITION BY order_date
CLUSTER BY category, region
OPTIONS (
    partition_expiration_days = 1825,  -- 5 years
    require_partition_filter  = TRUE,
    description               = "Partitioned sales fact table. Always filter on order_date."
);

-- Monthly revenue summary (materialized view)
CREATE MATERIALIZED VIEW IF NOT EXISTS `your_project.analytics.mv_monthly_revenue`
PARTITION BY DATE_TRUNC(order_month, MONTH)
CLUSTER BY category
OPTIONS (enable_refresh = true, refresh_interval_minutes = 60)
AS
SELECT
    DATE_TRUNC(order_date, MONTH)      AS order_month,
    category,
    region,
    COUNT(DISTINCT order_id)            AS total_orders,
    SUM(quantity)                       AS total_units,
    ROUND(SUM(total_revenue), 2)        AS total_revenue,
    ROUND(AVG(total_revenue), 2)        AS avg_order_value,
    COUNT(DISTINCT customer_id)         AS unique_customers
FROM `your_project.analytics.sales_fact`
WHERE order_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 YEAR)
GROUP BY 1, 2, 3;

-- Top customers by revenue (scheduled query — runs daily at 3 AM)
CREATE OR REPLACE VIEW `your_project.analytics.vw_top_customers` AS
SELECT
    customer_id,
    COUNT(DISTINCT order_id)             AS total_orders,
    SUM(quantity)                        AS total_units_purchased,
    ROUND(SUM(total_revenue), 2)         AS lifetime_revenue,
    ROUND(AVG(total_revenue), 2)         AS avg_order_value,
    MIN(order_date)                      AS first_order_date,
    MAX(order_date)                      AS last_order_date,
    DATE_DIFF(CURRENT_DATE(), MAX(order_date), DAY) AS days_since_last_order,
    CASE
        WHEN SUM(total_revenue) >= 10000 THEN 'Platinum'
        WHEN SUM(total_revenue) >= 5000  THEN 'Gold'
        WHEN SUM(total_revenue) >= 1000  THEN 'Silver'
        ELSE 'Bronze'
    END AS customer_tier,
    -- RFM-style recency score
    CASE
        WHEN DATE_DIFF(CURRENT_DATE(), MAX(order_date), DAY) <= 30  THEN 5
        WHEN DATE_DIFF(CURRENT_DATE(), MAX(order_date), DAY) <= 90  THEN 4
        WHEN DATE_DIFF(CURRENT_DATE(), MAX(order_date), DAY) <= 180 THEN 3
        WHEN DATE_DIFF(CURRENT_DATE(), MAX(order_date), DAY) <= 365 THEN 2
        ELSE 1
    END AS recency_score
FROM `your_project.analytics.sales_fact`
WHERE order_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 YEAR)
GROUP BY customer_id;

-- Cost-optimized query pattern example (always partition-prune)
-- SELECT * FROM `your_project.analytics.sales_fact`
-- WHERE order_date BETWEEN '2024-01-01' AND '2024-12-31'   ← partition filter REQUIRED
--   AND category = 'Electronics'                            ← uses clustering
