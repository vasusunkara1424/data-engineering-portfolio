# Project 01 — ETL Pipeline

**Roles**: ETL Developer · Data Integration Engineer · Data Pipeline Engineer

## Overview
A production-ready ETL pipeline that extracts sales data from CSV files, transforms and cleans it using Pandas, and loads it into a PostgreSQL database. Includes logging, error handling, and data validation.

## Features
- Multi-source extraction (CSV, JSON, REST API simulation)
- Data validation & quality checks
- Incremental loading with upsert logic
- Structured logging & alerting
- Unit tests with pytest

## Tech Stack
- Python 3.10+, Pandas, SQLAlchemy, psycopg2, pytest

## Setup
```bash
pip install -r requirements.txt
# Set up PostgreSQL connection
cp .env.example .env  # fill in your DB credentials
python src/pipeline.py
```

## Run Tests
```bash
pytest tests/ -v
```

## Project Structure
```
01-etl-pipeline/
├── src/
│   ├── pipeline.py        # Main orchestrator
│   ├── extractor.py       # Data extraction logic
│   ├── transformer.py     # Transformation & cleaning
│   └── loader.py          # Database loading
├── data/
│   └── sample_sales.csv   # Sample input data
├── tests/
│   └── test_pipeline.py
├── requirements.txt
└── .env.example
```
