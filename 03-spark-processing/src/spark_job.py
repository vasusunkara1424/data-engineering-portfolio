"""
PySpark Batch Processing Job
Roles: Spark Developer, Big Data Engineer

Demonstrates:
- SparkSession creation with optimized config
- DataFrame transformations
- Window functions
- Broadcast joins
- Partitioned writes
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("SparkJob")


def create_spark_session(app_name: str = "DataEngineeringDemo") -> SparkSession:
    """Create an optimized SparkSession."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")                          # Adaptive Query Execution
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )


def load_sales_data(spark: SparkSession, path: str = "data/sample_sales.csv"):
    """Load and cast raw sales data."""
    schema = StructType([
        StructField("order_id",     StringType(),  True),
        StructField("customer_id",  StringType(),  True),
        StructField("product_id",   StringType(),  True),
        StructField("quantity",     IntegerType(), True),
        StructField("unit_price",   DoubleType(),  True),
        StructField("order_date",   StringType(),  True),
        StructField("category",     StringType(),  True),
        StructField("region",       StringType(),  True),
    ])
    df = spark.read.csv(path, header=True, schema=schema)
    df = df.withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
    logger.info(f"Loaded {df.count():,} records from {path}")
    return df


def compute_revenue_metrics(df):
    """Add revenue and profit metrics."""
    return df.withColumn("total_revenue", F.round(F.col("quantity") * F.col("unit_price"), 2)) \
             .withColumn("order_year",    F.year("order_date")) \
             .withColumn("order_month",   F.month("order_date")) \
             .withColumn("order_quarter", F.quarter("order_date"))


def compute_customer_rankings(df):
    """
    Rank customers by revenue within each region using window functions.
    Demonstrates: RANK(), DENSE_RANK(), ROW_NUMBER(), running totals.
    """
    window_by_region = Window.partitionBy("region").orderBy(F.desc("total_customer_revenue"))
    window_running    = Window.partitionBy("region").orderBy("order_date").rowsBetween(Window.unboundedPreceding, 0)

    customer_revenue = df.groupBy("customer_id", "region", "order_date").agg(
        F.sum("total_revenue").alias("total_customer_revenue"),
        F.count("order_id").alias("order_count")
    )

    return customer_revenue \
        .withColumn("revenue_rank",        F.rank().over(window_by_region)) \
        .withColumn("dense_rank",          F.dense_rank().over(window_by_region)) \
        .withColumn("running_total",       F.sum("total_customer_revenue").over(window_running)) \
        .withColumn("pct_of_region_total", F.round(
            F.col("total_customer_revenue") / F.sum("total_customer_revenue").over(
                Window.partitionBy("region")
            ) * 100, 2
        ))


def broadcast_join_with_products(spark, sales_df):
    """Demonstrate broadcast join for small dimension tables."""
    products_data = [
        ("PROD-A1", "Electronics", "Laptops", 0.15),
        ("PROD-B2", "Electronics", "Peripherals", 0.20),
        ("PROD-C3", "Electronics", "Accessories", 0.25),
    ]
    products_schema = ["product_id", "category", "subcategory", "margin_pct"]
    products_df = spark.createDataFrame(products_data, products_schema)

    # Broadcast the small dimension table to avoid shuffle
    enriched = sales_df.join(
        F.broadcast(products_df),
        on="product_id",
        how="left"
    ).withColumn(
        "estimated_profit",
        F.round(F.col("total_revenue") * F.col("margin_pct"), 2)
    )
    logger.info("Broadcast join with products dimension complete")
    return enriched


def aggregate_by_category_month(df):
    """Monthly sales summary per category."""
    return df.groupBy("category", "order_year", "order_month").agg(
        F.count("order_id").alias("total_orders"),
        F.sum("quantity").alias("total_units"),
        F.sum("total_revenue").alias("total_revenue"),
        F.avg("total_revenue").alias("avg_order_value"),
        F.countDistinct("customer_id").alias("unique_customers")
    ).orderBy("order_year", "order_month", F.desc("total_revenue"))


def write_partitioned(df, output_path: str = "/tmp/spark_output/sales"):
    """Write partitioned Parquet output."""
    df.write \
      .mode("overwrite") \
      .partitionBy("order_year", "order_month") \
      .parquet(output_path)
    logger.info(f"Partitioned Parquet written to {output_path}")


def run():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Loading data...")
    raw_df = load_sales_data(spark)

    logger.info("Computing revenue metrics...")
    sales_df = compute_revenue_metrics(raw_df)
    sales_df.cache()  # Cache for reuse

    logger.info("Computing customer rankings with window functions...")
    ranked_df = compute_customer_rankings(sales_df)
    ranked_df.show(10, truncate=False)

    logger.info("Performing broadcast join with products...")
    enriched_df = broadcast_join_with_products(spark, sales_df)

    logger.info("Aggregating by category and month...")
    summary_df = aggregate_by_category_month(enriched_df)
    summary_df.show(20, truncate=False)

    logger.info("Writing output...")
    write_partitioned(summary_df)

    spark.stop()
    logger.info("Spark job complete")


if __name__ == "__main__":
    run()
