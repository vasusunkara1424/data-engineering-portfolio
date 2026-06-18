-- ============================================================
-- Hive DDL — Partitioned & Bucketed Tables
-- Roles: Hadoop Developer, Big Data Engineer
-- ============================================================

-- Set Hive optimizations
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.vectorized.execution.enabled = true;
SET hive.vectorized.execution.reduce.enabled = true;
SET hive.cbo.enable = true;
SET hive.compute.query.using.stats = true;

-- External table over raw CSV on HDFS
CREATE EXTERNAL TABLE IF NOT EXISTS raw.sales_orders (
    order_id        STRING,
    customer_id     STRING,
    product_id      STRING,
    quantity        INT,
    unit_price      DOUBLE,
    total_revenue   DOUBLE,
    order_date      STRING,
    category        STRING,
    region          STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs:///data/raw/sales_orders/'
TBLPROPERTIES ("skip.header.line.count"="1");

-- Managed ORC table: partitioned by year/month, bucketed by region
CREATE TABLE IF NOT EXISTS analytics.sales_fact (
    order_id        STRING,
    customer_id     STRING,
    product_id      STRING,
    quantity        INT,
    unit_price      DOUBLE,
    total_revenue   DOUBLE,
    category        STRING
)
PARTITIONED BY (order_year INT, order_month INT, region STRING)
CLUSTERED BY (customer_id) INTO 32 BUCKETS
STORED AS ORC
TBLPROPERTIES (
    "orc.compress"       = "SNAPPY",
    "orc.stripe.size"    = "67108864",
    "orc.bloom.filter.columns" = "customer_id,product_id",
    "transactional"      = "true"   -- enables ACID for Hive 3+
);

-- Load from raw → analytics (dynamic partition insert)
INSERT OVERWRITE TABLE analytics.sales_fact
PARTITION (order_year, order_month, region)
SELECT
    order_id,
    customer_id,
    product_id,
    CAST(quantity AS INT),
    CAST(unit_price AS DOUBLE),
    CAST(total_revenue AS DOUBLE),
    category,
    YEAR(TO_DATE(order_date))   AS order_year,
    MONTH(TO_DATE(order_date))  AS order_month,
    UPPER(region)               AS region
FROM raw.sales_orders
WHERE order_id IS NOT NULL
  AND CAST(quantity AS INT) > 0
  AND CAST(unit_price AS DOUBLE) > 0;

-- Verify partitions
SHOW PARTITIONS analytics.sales_fact;

-- ANALYZE TABLE to update statistics (used by CBO)
ANALYZE TABLE analytics.sales_fact
COMPUTE STATISTICS FOR COLUMNS order_id, customer_id, product_id, total_revenue;
