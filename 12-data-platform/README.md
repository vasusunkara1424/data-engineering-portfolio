# Project 12 — Data Platform Infrastructure

**Roles**: Data Platform Engineer · Data Infrastructure Engineer · DataOps Engineer

## Overview
Infrastructure-as-code for a complete modern data platform: Terraform provisions cloud resources, Docker Compose runs the local stack (Airflow, PostgreSQL, MinIO), and Airflow DAGs orchestrate the full data pipeline.

## Architecture
```
Terraform (Cloud Resources)
    ├── S3/GCS data lake
    ├── Redshift/BigQuery warehouse
    └── Networking & IAM

Docker Compose (Local Dev)
    ├── Apache Airflow 2.8
    ├── PostgreSQL (metadata + data)
    ├── MinIO (S3-compatible local)
    └── Redis (Celery broker)

Airflow DAGs
    ├── daily_etl_pipeline
    ├── dbt_run_dag
    └── data_quality_dag
```

## Setup
```bash
# Local stack
docker-compose up -d
open http://localhost:8080   # Airflow UI (admin/admin)
open http://localhost:9001   # MinIO UI

# Terraform
cd terraform && terraform init && terraform apply
```
