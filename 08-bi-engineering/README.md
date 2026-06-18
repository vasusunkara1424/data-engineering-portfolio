# Project 08 — BI Engineering

**Roles**: Business Intelligence Engineer · Analytics Engineer · Data Modeling Engineer

## Overview
Full BI engineering setup: dbt semantic layer with staging/marts models, metrics definitions, and optimized reporting SQL. Covers KPI calculation, cohort analysis, and executive dashboard queries.

## Features
- dbt staging → marts pipeline
- Metrics layer (revenue, retention, churn)
- Executive KPI dashboard SQL
- Product performance reports
- Customer lifetime value (CLV) model
- dbt tests: uniqueness, not_null, accepted_values, relationships

## Tech Stack
- dbt Core, PostgreSQL, SQL

## Setup
```bash
pip install dbt-postgres
cd dbt_project
dbt seed && dbt run && dbt test
dbt docs generate && dbt docs serve
```
