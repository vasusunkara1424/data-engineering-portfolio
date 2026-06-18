# Project 11 — Big Data Hadoop

**Roles**: Hadoop Developer · Big Data Engineer · Data Platform Engineer

## Overview
Big data processing patterns using PySpark with HDFS-compatible storage, Hive metastore integration, and partitioned data lake management. Demonstrates MapReduce concepts implemented in PySpark, ORC/Parquet formats, and Hive DDL.

## Features
- PySpark jobs simulating MapReduce patterns
- Hive external tables over HDFS/S3
- ORC + Parquet format benchmarking
- Partitioned & bucketed Hive tables
- HDFS file management utilities
- Spark SQL + HiveContext integration

## Tech Stack
- Apache Spark 3.5, Apache Hive, HDFS (or S3-compatible), Python

## Setup
```bash
# With local Hadoop (or use MinIO for S3-compatible)
pip install pyspark==3.5.0
python src/mapreduce_patterns.py
python src/hive_integration.py
```
