# Healthcare Eligibility Pipeline

This project implements a configuration-driven data ingestion pipeline for healthcare eligibility files.

## Overview
The pipeline ingests eligibility data from multiple partners with different file formats and schemas, applies standardized transformations, and produces a unified dataset for downstream consumption.

## Design
- Partner-specific logic is fully externalized into YAML configuration files
- No code changes are required to onboard a new partner
- Built using PySpark for Databricks compatibility

## Configuration
Each partner is defined via a YAML file under `configs/partners/` specifying:
- File path and delimiter
- Column mappings to a standard schema
- Date format for transformation

## Standardized Output Fields
- external_id
- first_name
- last_name
- dob (ISO-8601)
- email (lowercase)
- phone (XXX-XXX-XXXX)
- partner_code

## How to Run
```bash
pip install pyspark pyyaml
python3 src/runner.py
