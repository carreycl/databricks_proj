# Food Delivery ELT Pipeline

## Project Overview

An automated ELT workflow built using Databricks Free Edition,
Lakeflow Jobs, Lakeflow Spark Declarative Pipelines, and Unity Catalog.

## Workflow

```text
load_bronze
    ↓
transform_pipeline
    ↓
quality_check
    ↓
If/else Condition
    ├── PASS → publish_report
    └── FAIL → raise_alert
```

## Key Features

- Parameterized daily CSV ingestion
- Idempotent loading using Delta Lake replaceWhere
- Bronze, Silver, and Gold architecture
- Data quality expectations with DROP and WARN actions
- Conditional workflow branching with a 5% quality threshold
- Quality alert logging and data lineage

## Test Results

| Run Date | Bronze Rows | Silver Rows | Drop Rate | Status |
|---|---:|---:|---:|---|
| 2026-12-01 | 1484 | 1477 | 0.47% | PASS |
| 2026-12-05 | 1464 | 1350 | 7.79% | FAIL |

## Technologies

- Databricks
- PySpark
- Delta Lake
- Unity Catalog
- Lakeflow Jobs
- Lakeflow Spark Declarative Pipelines
