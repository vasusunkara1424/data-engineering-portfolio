# Project 05 — GCP BigQuery Pipeline

**Roles**: GCP Data Engineer · Cloud Data Engineer · Analytics Engineer

## Overview
Data pipeline on Google Cloud Platform: raw data lands in GCS → Dataflow (Apache Beam) processes it → loads into BigQuery. Includes partitioned/clustered tables, scheduled queries, and cost optimization patterns.

## Architecture
```
GCS (raw/) → Dataflow (Beam) → BigQuery (partitioned + clustered) → Scheduled Queries → Looker Studio
```

## Features
- Apache Beam pipeline with Dataflow runner
- BigQuery partitioned (by date) + clustered (by category) tables
- BigQuery DDL: tables, views, materialized views
- Scheduled queries for daily aggregations
- Cost optimization (partition pruning, clustering)
- Terraform for GCP resources

## Setup
```bash
pip install apache-beam[gcp]==2.53.0 google-cloud-bigquery
python dataflow/beam_pipeline.py \
  --runner=DataflowRunner \
  --project=YOUR_PROJECT \
  --region=us-central1 \
  --temp_location=gs://YOUR_BUCKET/tmp
```
