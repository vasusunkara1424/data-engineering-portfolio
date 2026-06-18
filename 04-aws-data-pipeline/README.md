# Project 04 — AWS Data Pipeline

**Roles**: AWS Data Engineer · Cloud Data Engineer · Data Infrastructure Engineer

## Overview
End-to-end cloud data pipeline on AWS: raw data lands in S3 → AWS Glue ETL transforms it → loads into Redshift → triggers Lambda notification. Includes Terraform for infrastructure provisioning.

## Architecture
```
S3 (raw/) → Glue Crawler → Glue ETL Job → S3 (processed/) → Redshift COPY → Lambda Alert
```

## Features
- AWS Glue ETL job with PySpark
- S3 data lake partitioning (year/month/day)
- Redshift COPY command via manifest
- AWS Lambda post-load notification
- Terraform IaC for all resources
- IAM roles & policies (least privilege)

## Tech Stack
- AWS Glue, S3, Redshift, Lambda, IAM, CloudWatch
- Terraform, Python 3.10+, Boto3

## Setup
```bash
# Deploy infrastructure
cd terraform
terraform init
terraform plan
terraform apply

# Deploy Glue job
aws glue create-job --cli-input-json file://glue_scripts/job_config.json
```
