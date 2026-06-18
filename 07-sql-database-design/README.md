# Project 07 — SQL & Database Design

**Roles**: Database Engineer · SQL Developer · Data Warehouse Engineer

## Overview
Advanced SQL patterns for data engineering: schema design (3NF + denormalized analytics), complex queries, stored procedures, indexing strategies, performance tuning, and database migration scripts.

## Features
- 3NF OLTP schema + denormalized OLAP schema
- Window functions: LAG, LEAD, RANK, NTILE, running totals
- CTEs and recursive queries
- Stored procedures with error handling
- Index design & query optimization
- Partitioning strategies
- Database migration scripts

## Tech Stack
- PostgreSQL 15+

## Run
```bash
psql -U postgres -d mydb -f schemas/create_tables.sql
psql -U postgres -d mydb -f queries/advanced_analytics.sql
psql -U postgres -d mydb -f procedures/stored_procs.sql
```
