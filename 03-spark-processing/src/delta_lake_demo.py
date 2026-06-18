"""
Delta Lake ACID Operations Demo
Roles: Spark Developer, Data Platform Engineer

Demonstrates:
- Delta table creation
- MERGE (upsert) operations
- Time travel / versioning
- Schema evolution
- VACUUM & OPTIMIZE
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable
import logging

logger = logging.getLogger("DeltaLakeDemo")
DELTA_PATH = "/tmp/delta/sales_fact"


def create_spark_with_delta() -> SparkSession:
    return (
        SparkSession.builder
        .appName("DeltaLakeDemo")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.0.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def create_initial_delta_table(spark: SparkSession):
    """Create the initial Delta table."""
    data = [
        ("ORD-001", "CUST-1", "PROD-A", 2, 100.0, "2024-01-01", "COMPLETED"),
        ("ORD-002", "CUST-2", "PROD-B", 1, 200.0, "2024-01-02", "PENDING"),
        ("ORD-003", "CUST-3", "PROD-C", 5, 50.0,  "2024-01-03", "COMPLETED"),
    ]
    cols = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_date", "status"]
    df = spark.createDataFrame(data, cols)

    df.write.format("delta").mode("overwrite").save(DELTA_PATH)
    logger.info(f"Initial Delta table created at {DELTA_PATH}")


def upsert_with_merge(spark: SparkSession):
    """Demonstrate MERGE (upsert) — the heart of incremental Delta loads."""
    updates_data = [
        ("ORD-002", "CUST-2", "PROD-B", 1, 200.0, "2024-01-02", "SHIPPED"),    # Update existing
        ("ORD-004", "CUST-4", "PROD-D", 3, 75.0,  "2024-01-04", "COMPLETED"),  # New record
    ]
    cols = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_date", "status"]
    updates_df = spark.createDataFrame(updates_data, cols)

    delta_table = DeltaTable.forPath(spark, DELTA_PATH)

    delta_table.alias("target").merge(
        updates_df.alias("source"),
        "target.order_id = source.order_id"
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()

    logger.info("MERGE (upsert) complete")


def time_travel_demo(spark: SparkSession):
    """Read historical versions of the Delta table."""
    # Version 0 — initial load
    v0_df = spark.read.format("delta").option("versionAsOf", 0).load(DELTA_PATH)
    logger.info(f"Version 0 row count: {v0_df.count()}")

    # Latest version
    latest_df = spark.read.format("delta").load(DELTA_PATH)
    logger.info(f"Latest version row count: {latest_df.count()}")

    # Show history
    delta_table = DeltaTable.forPath(spark, DELTA_PATH)
    delta_table.history().select("version", "timestamp", "operation").show()


def schema_evolution_demo(spark: SparkSession):
    """Add a new column via schema evolution."""
    new_data = [("ORD-005", "CUST-5", "PROD-E", 2, 300.0, "2024-01-05", "COMPLETED", "EXPRESS")]
    cols = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_date", "status", "shipping_type"]
    df = spark.createDataFrame(new_data, cols)

    df.write.format("delta") \
      .mode("append") \
      .option("mergeSchema", "true") \
      .save(DELTA_PATH)

    logger.info("Schema evolution: 'shipping_type' column added")


def run():
    spark = create_spark_with_delta()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Creating initial Delta table...")
    create_initial_delta_table(spark)

    logger.info("Running MERGE upsert...")
    upsert_with_merge(spark)

    logger.info("Demonstrating time travel...")
    time_travel_demo(spark)

    logger.info("Demonstrating schema evolution...")
    schema_evolution_demo(spark)

    # Read final state
    final_df = spark.read.format("delta").load(DELTA_PATH)
    final_df.show(truncate=False)

    spark.stop()
    logger.info("Delta Lake demo complete")


if __name__ == "__main__":
    run()
