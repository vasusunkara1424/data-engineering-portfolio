# Project 09 — DataOps CI/CD

**Roles**: DataOps Engineer · Data Platform Engineer · Analytics Engineer

## Overview
DataOps pipeline implementing CI/CD for data workflows: automated testing with Great Expectations, dbt test gates, data quality checks, and GitHub Actions pipelines for every PR and deployment.

## Features
- GitHub Actions CI/CD for dbt
- Great Expectations data quality suites
- Automated schema drift detection
- Data freshness alerts
- PR-based data review workflow
- Environment promotion (dev → staging → prod)

## Tech Stack
- GitHub Actions, dbt, Great Expectations, Python, pytest

## Pipeline Stages
1. Lint & validate dbt models
2. Run dbt tests (uniqueness, not_null, relationships)
3. Run Great Expectations data quality suites
4. Deploy to staging (on merge to main)
5. Promote to prod (manual approval)
