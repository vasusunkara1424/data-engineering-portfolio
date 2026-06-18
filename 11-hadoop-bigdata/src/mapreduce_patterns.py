"""
MapReduce Patterns in PySpark
Roles: Hadoop Developer, Big Data Engineer

Demonstrates classic MapReduce patterns implemented in PySpark:
- Word Count (hello world of MapReduce)
- Inverted Index
- Top-N per group
- Secondary Sort
- Custom Partitioner
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import logging

logger = logging.getLogger("MapReducePatterns")


def create_spark(app_name: str = "MapReducePatterns") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
        .enableHiveSupport()  # Requires Hive metastore
        .getOrCreate()
    )


# ── PATTERN 1: Word Count (classic MapReduce) ─────────────────────────────────
def word_count(spark: SparkSession, text_path: str):
    """Classic word count — Map: split words, Reduce: count per word."""
    df = spark.read.text(text_path)
    return (
        df.select(F.explode(F.split(F.col("value"), r"\s+")).alias("word"))
          .filter(F.col("word") != "")
          .groupBy("word")
          .count()
          .orderBy(F.desc("count"))
    )


# ── PATTERN 2: Inverted Index ─────────────────────────────────────────────────
def inverted_index(spark: SparkSession, docs: list):
    """Build word → list of document IDs mapping."""
    rows = [(doc_id, text) for doc_id, text in docs]
    df = spark.createDataFrame(rows, ["doc_id", "text"])

    return (
        df.select(
            F.col("doc_id"),
            F.explode(F.split(F.lower(F.col("text")), r"\W+")).alias("word")
        )
        .filter(F.col("word") != "")
        .groupBy("word")
        .agg(F.collect_set("doc_id").alias("doc_ids"), F.count("doc_id").alias("doc_frequency"))
        .orderBy(F.desc("doc_frequency"))
    )


# ── PATTERN 3: Top-N Per Group ────────────────────────────────────────────────
def top_n_per_group(spark: SparkSession, sales_path: str, n: int = 5):
    """
    Top N products by revenue per category.
    MapReduce equiv: map (category, product, revenue) → reduce (rank within category).
    """
    df = spark.read.parquet(sales_path) if sales_path.endswith(".parquet") else spark.read.csv(sales_path, header=True, inferSchema=True)

    window = Window.partitionBy("category").orderBy(F.desc("total_revenue"))
    return (
        df.withColumn("revenue", F.col("quantity") * F.col("unit_price"))
          .groupBy("category", "product_id", "product_name")
          .agg(F.sum("revenue").alias("total_revenue"), F.sum("quantity").alias("total_units"))
          .withColumn("rank", F.rank().over(window))
          .filter(F.col("rank") <= n)
          .orderBy("category", "rank")
    )


# ── PATTERN 4: Secondary Sort (sort by two keys) ──────────────────────────────
def secondary_sort(spark: SparkSession):
    """
    Sort by (customer_id ASC, order_date DESC) — secondary sort pattern.
    In Hadoop: custom WritableComparable + GroupingComparator.
    In Spark: just multi-column orderBy.
    """
    data = [
        ("C1", "2024-01-10", 200.0),
        ("C1", "2024-01-05", 150.0),
        ("C2", "2024-01-08", 300.0),
        ("C1", "2024-01-15", 400.0),
        ("C2", "2024-01-03", 100.0),
    ]
    df = spark.createDataFrame(data, ["customer_id", "order_date", "revenue"])
    return df.orderBy(F.asc("customer_id"), F.desc("order_date"))


# ── PATTERN 5: Custom Repartition (Partitioner simulation) ───────────────────
def custom_repartition(spark: SparkSession, df, partition_col: str = "region", num_partitions: int = 4):
    """
    Simulate a custom Hadoop Partitioner — repartition data by a business key.
    Ensures all records for a region go to the same Spark partition (executor).
    """
    return df.repartition(num_partitions, partition_col)


def run():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("=== MapReduce Pattern: Inverted Index ===")
    docs = [
        ("doc1", "spark hadoop big data processing"),
        ("doc2", "hadoop mapreduce programming guide"),
        ("doc3", "spark streaming real time data"),
        ("doc4", "big data analytics with spark sql"),
    ]
    index_df = inverted_index(spark, docs)
    index_df.show(20, truncate=False)

    logger.info("=== MapReduce Pattern: Secondary Sort ===")
    sorted_df = secondary_sort(spark)
    sorted_df.show()

    spark.stop()
    logger.info("MapReduce patterns demo complete")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
