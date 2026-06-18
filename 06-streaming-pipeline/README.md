# Project 06 — Streaming Data Pipeline

**Roles**: Streaming Data Engineer · Data Pipeline Engineer · Big Data Engineer

## Overview
Real-time data pipeline using Apache Kafka as the message broker and PySpark Structured Streaming as the consumer. Processes order events in near-real-time with windowed aggregations and writes results to PostgreSQL.

## Architecture
```
Order Events → Kafka Producer → Kafka Topic → PySpark Structured Streaming → PostgreSQL / S3
```

## Features
- Kafka producer simulating real-time order events
- PySpark Structured Streaming consumer
- Tumbling + sliding window aggregations
- Watermarking for late data handling
- Checkpoint-based fault tolerance
- Output to PostgreSQL and Parquet

## Tech Stack
- Apache Kafka, PySpark 3.5, Python, PostgreSQL

## Setup
```bash
# Start Kafka (Docker)
docker-compose up -d

# Run producer (simulates events)
python src/kafka_producer.py

# Run Spark streaming consumer
python src/spark_streaming_consumer.py
```
