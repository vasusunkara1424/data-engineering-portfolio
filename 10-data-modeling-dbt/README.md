# Project 10 — Data Modeling with dbt

**Roles**: Data Modeling Engineer · Analytics Engineer · Data Warehouse Engineer

## Overview
Production-grade dbt project with a complete 3-layer architecture: staging (source cleaning) → intermediate (business logic) → marts (final reporting tables). Demonstrates dimensional modeling, grain definition, and dbt best practices.

## Architecture
```
Sources (raw DB)
    ↓
Staging (stg_*)     — 1:1 with source, light cleaning only
    ↓
Intermediate (int_*) — business logic, joins, calculations
    ↓
Marts (dim_*, fct_*) — final tables for BI tools
```

## Features
- Full 3-layer dbt project
- Dimensional modeling (facts + dims)
- Grain documentation for every model
- dbt macros for reusable logic
- Schema YAML with tests + docs
- Incremental models for large tables

## Setup
```bash
pip install dbt-postgres
dbt deps && dbt seed && dbt run && dbt test
dbt docs generate && dbt docs serve --port 8080
```
