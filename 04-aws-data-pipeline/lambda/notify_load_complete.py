"""
AWS Lambda — Post-Load Notification
Triggered by S3 event after Glue job writes processed data.
Sends SNS notification with load summary.
"""
import json
import boto3
import os
import logging
from datetime import datetime

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sns    = boto3.client("sns")
s3     = boto3.client("s3")
glue   = boto3.client("glue")

SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]
GLUE_JOB_NAME = os.environ.get("GLUE_JOB_NAME", "de-portfolio-sales-etl")


def get_latest_glue_run_stats(job_name: str) -> dict:
    """Fetch the latest Glue job run metrics."""
    try:
        runs = glue.get_job_runs(JobName=job_name, MaxResults=1)["JobRuns"]
        if runs:
            run = runs[0]
            return {
                "status":        run.get("JobRunState"),
                "started_at":    str(run.get("StartedOn", "")),
                "completed_at":  str(run.get("CompletedOn", "")),
                "duration_sec":  run.get("ExecutionTime", 0),
                "dpu_seconds":   run.get("DPUSeconds", 0),
            }
    except Exception as e:
        logger.warning(f"Could not fetch Glue run stats: {e}")
    return {}


def count_s3_objects(bucket: str, prefix: str) -> int:
    """Count objects in an S3 prefix."""
    paginator = s3.get_paginator("list_objects_v2")
    total = sum(
        page.get("KeyCount", 0)
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
    )
    return total


def lambda_handler(event, context):
    logger.info(f"Event received: {json.dumps(event)}")

    # Parse S3 event
    record       = event["Records"][0]["s3"]
    bucket       = record["bucket"]["name"]
    key          = record["object"]["key"]
    size_bytes   = record["object"].get("size", 0)

    # Get Glue run stats
    glue_stats = get_latest_glue_run_stats(GLUE_JOB_NAME)

    # Count processed files
    processed_count = count_s3_objects(bucket, "processed/")

    # Build notification message
    message = {
        "pipeline":        "Sales ETL Pipeline",
        "status":          "SUCCESS",
        "trigger_file":    f"s3://{bucket}/{key}",
        "file_size_kb":    round(size_bytes / 1024, 2),
        "processed_files": processed_count,
        "glue_job":        glue_stats,
        "timestamp":       datetime.utcnow().isoformat() + "Z",
    }

    subject = f"[DATA PIPELINE] Sales ETL Complete — {datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC"

    # Publish to SNS
    sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=subject,
        Message=json.dumps(message, indent=2),
    )

    logger.info(f"Notification sent to SNS: {SNS_TOPIC_ARN}")
    return {"statusCode": 200, "body": "Notification sent"}
