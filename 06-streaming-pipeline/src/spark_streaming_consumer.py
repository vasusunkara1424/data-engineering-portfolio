"""
PySpark Structured Streaming Consumer
Roles: Streaming Data Engineer, Spark Developer

Consumes order events from Kafka, applies windowed aggregations,
writes results to PostgreSQL and Parquet checkpoints.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)
import logging

logger = logging.getLogger("SparkStreaming")

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC     = "order-events"
CHECKPOINT_PATH = "/tmp/streaming_checkpoints/order_events"
OUTPUT_PATH     = "/tmp/streaming_output/"
JDBC_URL        = "jdbc:postgresql://localhost:5432/analytics"
JDBC_TABLE      = "streaming_order_agg"


# JSON schema matching Kafka message structure
ORDER_SCHEMA = StructType([
    StructField("event_id",         StringType(),    True),
    StructField("event_type",       StringType(),    True),
    StructField("order_id",         StringType(),    True),
    StructField("customer_id",      StringType(),    True),
    StructField("product_id",       StringType(),    True),
    StructField("category",         StringType(),    True),
    StructField("region",           StringType(),    True),
    StructField("quantity",         IntegerType(),   True),
    StructField("unit_price",       DoubleType(),    True),
    StructField("total_revenue",    DoubleType(),    True),
    StructField("status",           StringType(),    True),
    StructField("event_timestamp",  StringType(),    True),
])


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("OrderStreamingPipeline")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.postgresql:postgresql:42.6.0")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_PATH)
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession):
    """Subscribe to Kafka topic and parse JSON messages."""
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 10000)
        .load()
    )

    # Deserialize JSON payload
    parsed = raw_stream.select(
        F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("data"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).select(
        "data.*",
        "kafka_timestamp",
        F.to_timestamp("data.event_timestamp", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_ts"),
    )
    return parsed


def windowed_revenue_aggregation(df):
    """
    Tumbling 5-minute window: revenue and order count by category + region.
    Watermark handles late-arriving data up to 10 minutes.
    """
    return (
        df.withWatermark("event_ts", "10 minutes")
          .groupBy(
              F.window("event_ts", "5 minutes"),   # Tumbling window
              "category",
              "region",
          )
          .agg(
              F.count("order_id").alias("order_count"),
              F.sum("quantity").alias("total_units"),
              F.round(F.sum("total_revenue"), 2).alias("total_revenue"),
              F.round(F.avg("total_revenue"), 2).alias("avg_order_value"),
              F.countDistinct("customer_id").alias("unique_customers"),
          )
          .select(
              F.col("window.start").alias("window_start"),
              F.col("window.end").alias("window_end"),
              "category", "region",
              "order_count", "total_units", "total_revenue",
              "avg_order_value", "unique_customers",
              F.current_timestamp().alias("processed_at"),
          )
    )


def write_to_postgres(batch_df, batch_id: int):
    """Write each micro-batch to PostgreSQL."""
    if batch_df.isEmpty():
        return
    logger.info(f"Writing batch {batch_id} to PostgreSQL ({batch_df.count()} rows)")
    (
        batch_df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", JDBC_TABLE)
        .option("user", "postgres")
        .option("password", "password")
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )


def run():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Streaming job started — consuming from Kafka")

    stream_df = read_kafka_stream(spark)

    # Windowed aggregation stream
    agg_df = windowed_revenue_aggregation(stream_df)

    # Write windowed results to Postgres via foreachBatch
    query_pg = (
        agg_df.writeStream
        .outputMode("append")
        .foreachBatch(write_to_postgres)
        .trigger(processingTime="30 seconds")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/postgres")
        .start()
    )

    # Also write raw events to Parquet (data lake)
    query_parquet = (
        stream_df.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", f"{OUTPUT_PATH}/raw_events/")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/parquet")
        .partitionBy("category", "region")
        .trigger(processingTime="60 seconds")
        .start()
    )

    logger.info("Streaming queries running. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
