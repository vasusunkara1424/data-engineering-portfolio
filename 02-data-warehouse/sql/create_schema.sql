-- ============================================================
-- Data Warehouse Star Schema DDL
-- Role: Data Warehouse Engineer
-- ============================================================

CREATE SCHEMA IF NOT EXISTS dw;

-- ------------------------------------------------------------
-- DIMENSION: dim_dates (Date dimension)
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_dates (
    date_key        INTEGER PRIMARY KEY,   -- YYYYMMDD format
    full_date       DATE NOT NULL,
    day_of_week     SMALLINT,
    day_name        VARCHAR(10),
    day_of_month    SMALLINT,
    day_of_year     SMALLINT,
    week_of_year    SMALLINT,
    month_number    SMALLINT,
    month_name      VARCHAR(10),
    quarter         SMALLINT,
    year            SMALLINT,
    is_weekend      BOOLEAN,
    is_holiday      BOOLEAN DEFAULT FALSE
);

-- Populate dim_dates for 2020–2026
INSERT INTO dw.dim_dates
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER           AS date_key,
    d                                          AS full_date,
    EXTRACT(DOW FROM d)::SMALLINT             AS day_of_week,
    TO_CHAR(d, 'Day')                          AS day_name,
    EXTRACT(DAY FROM d)::SMALLINT             AS day_of_month,
    EXTRACT(DOY FROM d)::SMALLINT             AS day_of_year,
    EXTRACT(WEEK FROM d)::SMALLINT            AS week_of_year,
    EXTRACT(MONTH FROM d)::SMALLINT           AS month_number,
    TO_CHAR(d, 'Month')                        AS month_name,
    EXTRACT(QUARTER FROM d)::SMALLINT         AS quarter,
    EXTRACT(YEAR FROM d)::SMALLINT            AS year,
    EXTRACT(DOW FROM d) IN (0, 6)             AS is_weekend,
    FALSE                                      AS is_holiday
FROM GENERATE_SERIES('2020-01-01'::DATE, '2026-12-31'::DATE, '1 day') AS d
ON CONFLICT DO NOTHING;

-- ------------------------------------------------------------
-- DIMENSION: dim_customers (SCD Type 2)
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_customers (
    customer_sk         SERIAL PRIMARY KEY,
    customer_id         VARCHAR(50) NOT NULL,      -- Natural key
    customer_name       VARCHAR(200),
    email               VARCHAR(200),
    phone               VARCHAR(50),
    city                VARCHAR(100),
    state               VARCHAR(100),
    country             VARCHAR(100),
    customer_segment    VARCHAR(50),               -- Bronze/Silver/Gold/Platinum
    -- SCD Type 2 fields
    effective_date      DATE NOT NULL,
    expiry_date         DATE DEFAULT '9999-12-31',
    is_current          BOOLEAN DEFAULT TRUE,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_customers_id ON dw.dim_customers(customer_id);
CREATE INDEX idx_dim_customers_current ON dw.dim_customers(customer_id) WHERE is_current = TRUE;

-- ------------------------------------------------------------
-- DIMENSION: dim_products
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_products (
    product_sk      SERIAL PRIMARY KEY,
    product_id      VARCHAR(50) NOT NULL UNIQUE,
    product_name    VARCHAR(200),
    category        VARCHAR(100),
    subcategory     VARCHAR(100),
    brand           VARCHAR(100),
    unit_cost       NUMERIC(12, 2),
    list_price      NUMERIC(12, 2),
    is_active       BOOLEAN DEFAULT TRUE,
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_products_id ON dw.dim_products(product_id);
CREATE INDEX idx_dim_products_category ON dw.dim_products(category);

-- ------------------------------------------------------------
-- DIMENSION: dim_geography
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_geography (
    geography_sk    SERIAL PRIMARY KEY,
    postal_code     VARCHAR(20),
    city            VARCHAR(100),
    state           VARCHAR(100),
    country         VARCHAR(100),
    region          VARCHAR(100),
    latitude        NUMERIC(9, 6),
    longitude       NUMERIC(9, 6)
);

-- ------------------------------------------------------------
-- FACT: fact_orders
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.fact_orders (
    order_sk            BIGSERIAL PRIMARY KEY,
    order_id            VARCHAR(50) NOT NULL,
    order_line_id       VARCHAR(100) NOT NULL UNIQUE,
    -- Foreign keys to dimensions
    date_key            INTEGER REFERENCES dw.dim_dates(date_key),
    customer_sk         INTEGER REFERENCES dw.dim_customers(customer_sk),
    product_sk          INTEGER REFERENCES dw.dim_products(product_sk),
    geography_sk        INTEGER REFERENCES dw.dim_geography(geography_sk),
    -- Degenerate dimensions
    order_status        VARCHAR(50),
    shipping_method     VARCHAR(50),
    -- Measures (additive)
    quantity            INTEGER NOT NULL DEFAULT 0,
    unit_price          NUMERIC(12, 2),
    unit_cost           NUMERIC(12, 2),
    discount_amount     NUMERIC(12, 2) DEFAULT 0,
    gross_revenue       NUMERIC(14, 2),
    net_revenue         NUMERIC(14, 2),
    gross_profit        NUMERIC(14, 2),
    -- Audit
    etl_loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_fact_orders_date ON dw.fact_orders(date_key);
CREATE INDEX idx_fact_orders_customer ON dw.fact_orders(customer_sk);
CREATE INDEX idx_fact_orders_product ON dw.fact_orders(product_sk);

-- ------------------------------------------------------------
-- AGGREGATE: agg_daily_sales (Pre-aggregated for performance)
-- ------------------------------------------------------------
CREATE MATERIALIZED VIEW dw.agg_daily_sales AS
SELECT
    d.full_date,
    d.year,
    d.month_number,
    d.month_name,
    d.quarter,
    p.category,
    p.brand,
    c.country,
    c.customer_segment,
    COUNT(DISTINCT f.order_id)      AS total_orders,
    SUM(f.quantity)                 AS total_units_sold,
    SUM(f.gross_revenue)            AS total_gross_revenue,
    SUM(f.net_revenue)              AS total_net_revenue,
    SUM(f.gross_profit)             AS total_gross_profit,
    AVG(f.net_revenue)              AS avg_order_value
FROM dw.fact_orders f
JOIN dw.dim_dates     d ON f.date_key     = d.date_key
JOIN dw.dim_products  p ON f.product_sk   = p.product_sk
JOIN dw.dim_customers c ON f.customer_sk  = c.customer_sk AND c.is_current = TRUE
GROUP BY 1,2,3,4,5,6,7,8,9
WITH NO DATA;

CREATE UNIQUE INDEX ON dw.agg_daily_sales (full_date, category, brand, country, customer_segment);

-- Refresh materialized view
-- REFRESH MATERIALIZED VIEW CONCURRENTLY dw.agg_daily_sales;
