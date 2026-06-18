# Project 02 — Data Warehouse Design

**Roles**: Data Warehouse Engineer · Analytics Engineer · Database Engineer

## Overview
Star schema data warehouse design for an e-commerce platform. Includes dimension and fact tables, dbt transformation models, and optimized SQL queries for analytics.

## Features
- Star schema with fact and dimension tables
- Slowly Changing Dimensions (SCD Type 2)
- dbt models: staging → intermediate → marts
- Materialized views for analytics performance
- Data quality tests

## Tech Stack
- PostgreSQL / Amazon Redshift
- dbt Core
- SQL

## Setup
```bash
pip install dbt-postgres
cd dbt_project
dbt deps
dbt seed
dbt run
dbt test
```

## Schema
```
fact_orders ──── dim_customers
     |
     ├────────── dim_products
     |
     ├────────── dim_dates
     |
     └────────── dim_geography
```
