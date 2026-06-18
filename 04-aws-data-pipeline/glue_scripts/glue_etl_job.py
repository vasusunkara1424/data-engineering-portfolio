"""
AWS Glue ETL Job
Roles: AWS Data Engineer, Cloud Data Engineer

This script runs as an AWS Glue job.
It reads raw CSV from S3, transforms it, and writes partitioned Parquet back to S3.
The output is then loaded into Redshift via COPY command.

Deploy via: aws glue create-job or Terraform
"""
import sys
import logging
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

# -- Init --
args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "SOURCE_S3_PATH",
    "TARGET_S3_PATH",
    "REDSHIFT_CONNECTION",
    "REDSHIFT_TABLE",
])

sc          = SparkContext()
glueContext = GlueContext(sc)
spark       = glueContext.spark_session
job         = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = logging.getLogger()
logger.setLevel(logging.INFO)


# ── EXTRACT ──────────────────────────────────────────────────────────────────
logger.info(f"Reading from S3: {args['SOURCE_S3_PATH']}")
raw_dyf = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [args["SOURCE_S3_PATH"]], "recurse": True},
    format="csv",
    format_options={"withHeader": True, "quoteChar": '"', "separator": ","},
)
logger.info(f"Extracted {raw_dyf.count():,} records")


# ── TRANSFORM ─────────────────────────────────────────────────────────────────
# Convert to Spark DataFrame for richer transformations
df = raw_dyf.toDF()

df = (
    df
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("quantity").cast(IntegerType()) > 0)
    .filter(F.col("unit_price").cast(DoubleType()) > 0)
    .withColumn("quantity",      F.col("quantity").cast(IntegerType()))
    .withColumn("unit_price",    F.col("unit_price").cast(DoubleType()))
    .withColumn("total_revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("order_date",    F.to_date("order_date", "yyyy-MM-dd"))
    .withColumn("order_year",    F.year("order_date").cast("string"))
    .withColumn("order_month",   F.lpad(F.month("order_date").cast("string"), 2, "0"))
    .withColumn("order_day",     F.lpad(F.dayofmonth("order_date").cast("string"), 2, "0"))
    .withColumn("etl_job_name",  F.lit(args["JOB_NAME"]))
    .withColumn("etl_loaded_at", F.current_timestamp())
    .dropDuplicates(["order_id"])
)

logger.info(f"After transformation: {df.count():,} rows")

# Convert back to DynamicFrame
transformed_dyf = DynamicFrame.fromDF(df, glueContext, "transformed")


# ── LOAD TO S3 (Parquet, partitioned) ──────────────────────────────────────
logger.info(f"Writing processed Parquet to S3: {args['TARGET_S3_PATH']}")
glueContext.write_dynamic_frame.from_options(
    frame=transformed_dyf,
    connection_type="s3",
    connection_options={
        "path": args["TARGET_S3_PATH"],
        "partitionKeys": ["order_year", "order_month"],
    },
    format="parquet",
    format_options={"compression": "snappy"},
)


# ── LOAD TO REDSHIFT ──────────────────────────────────────────────────────────
logger.info(f"Loading to Redshift: {args['REDSHIFT_TABLE']}")
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=transformed_dyf,
    catalog_connection=args["REDSHIFT_CONNECTION"],
    connection_options={
        "dbtable": args["REDSHIFT_TABLE"],
        "database": "analytics",
        "preactions": f"DELETE FROM {args['REDSHIFT_TABLE']} WHERE etl_job_name = '{args['JOB_NAME']}'",
    },
    redshift_tmp_dir=f"{args['TARGET_S3_PATH']}/tmp/",
)

logger.info("Glue ETL job completed successfully")
job.commit()
