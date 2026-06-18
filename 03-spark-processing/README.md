# Project 03 — Spark Data Processing

**Roles**: Spark Developer · Big Data Engineer · Data Platform Engineer

## Overview
Large-scale data processing using PySpark. Covers batch processing, window functions, joins, Delta Lake integration, and performance tuning techniques.

## Features
- PySpark batch processing jobs
- Window functions & advanced aggregations
- Broadcast joins for performance
- Delta Lake for ACID transactions
- Data partitioning strategies
- Spark UI optimization tips

## Tech Stack
- Python 3.10+, PySpark 3.5, Delta Lake

## Setup
```bash
pip install pyspark==3.5.0 delta-spark==3.0.0
python src/spark_job.py
python src/delta_lake_demo.py
```

## Key Concepts Demonstrated
- `spark.sql` vs DataFrame API
- Partitioning & bucketing
- Caching strategies
- Delta Lake merge (upsert)
- Schema evolution
