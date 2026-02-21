# Metadata-Driven Data Platform

An enterprise data engineering framework built on **Azure Data Factory**, **Databricks**, and **Delta Lake**. Implements metadata-driven ETL pipelines, SCD-2 incremental loading, and an automated data quality engine using Databricks Labs DQX.

This repository demonstrates reusable architectural patterns extracted from production work on a multi-source analytics platform processing 20+ data sources across dev/test/prod environments.

> **Note:** This is an architectural reference, not a runnable application. Notebooks depend on Databricks runtime (`dbutils`, `spark`, Unity Catalog) and Azure infrastructure. The value is in the patterns, not standalone execution.

---

## Architecture

```
+---------------------+
|  Azure Data Factory  |
|  (Orchestration)     |
+---------+-----------+
          |
          |   Master Pipeline Pattern:
          |   1. Eligibility check (prevent concurrent runs)
          |   2. Start logging
          |   3. Ingest (Autoloader / ADF Copy)
          |   4. ODS Merge (HWM + SCD-2)
          |   5. Data quality (ODS layer)
          |   6. CDM Transform (S2T mapping)
          |   7. Data quality (CDM layer)
          |   8. Completion logging
          |
+---------v---------------------------------------------+
|              Azure Data Lake Gen2 (Delta Lake)         |
|                                                        |
|   Raw  ------>  ODS (SCD-2)  ------>  CDM (Curated)   |
|   (Ingestion)   (Incremental)        (Analytics-Ready) |
+---+--------------------+--------------------+---------+
    |                     |                    |
    v                     v                    v
+---+-----+  +-----------+-----------+  +-----+--------+
| Metadata |  |       Databricks       |  | DQ Results   |
| SQL DB   |  | - ETL Merge (PySpark)  |  | (Delta Lake) |
| - HWM    |  | - Autoloader           |  | - Granular   |
| - Config |  | - DQ Engine (DQX)      |  | - Aggregate  |
| - Logging|  | - Delta Maintenance    |  | - Snapshots  |
+----------+  +------------------------+  +--------------+
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Orchestration | Azure Data Factory (parameterized master/child pipelines) |
| Compute | Databricks (PySpark, Structured Streaming) |
| Storage | Azure Data Lake Gen2, Delta Lake (ACID transactions, time travel) |
| Metadata DB | SQL Server (ETL config, HWM tracking, pipeline logging, data rights) |
| Data Quality | Databricks Labs DQX (metadata-driven rule evaluation) |
| CI/CD | Azure DevOps |

---

## Repository Structure

```
.
+-- README.md
+-- notebooks/
|   +-- etl_merge_master.py          # Parallel ETL orchestrator with HWM dispatch
|   +-- etl_merge_child.py           # Per-table SCD-1/SCD-2 merge logic
|   +-- streaming_autoloader.py      # Structured Streaming ingestion (cloudFiles)
|   +-- delta_maintenance.py         # OPTIMIZE, VACUUM, Z-ORDER scheduling
|   +-- dq_evaluator.py              # DQ evaluation engine (DQX integration)
|   +-- dq_utility.py                # DQ helpers: YAML gen, result parsing, metadata
|   +-- dq_metadata_insert.py        # SCD-2 versioned DQ rule management
|   +-- dq_statistical_profiling.py  # Anomaly detection via rolling statistical bounds
+-- sql/
|   +-- ddl_metadata.sql             # ETL metadata, logging, and config tables
|   +-- ddl_data_quality.sql         # DQ metadata and results tables (Delta Lake)
|   +-- stored_procedures.sql        # Pipeline control, ETL dispatch, connection resolution
+-- pipelines/
|   +-- adf/
|       +-- master_pipeline.json     # ADF master orchestrator template
|       +-- dq_pipeline.json         # ADF data quality pipeline template
+-- docs/
    +-- architecture.md              # Detailed design decisions and rationale
```

---

## Key Engineering Patterns

### Metadata-Driven ETL

All pipeline behavior is driven by configuration tables rather than hardcoded logic. Source definitions, table mappings, SCD types, high-watermark dates, and data rights are stored in SQL Server and resolved at runtime. Adding a new data source requires only metadata inserts -- zero code changes.

**Tables:** `ods_etl_metadata` (per-table config), `ods_etl_sources` (per-source config), `pipeline_run_control` (execution gating)

### High-Watermark Incremental Loading with SCD-2

The ODS layer tracks the maximum processed timestamp per table (`max_load_date`). Each run processes only records newer than the watermark. The merge logic supports:

- **SCD Type 1:** Upsert via Delta Lake `MERGE` -- overwrite existing, insert new
- **SCD Type 2:** Versioned history with `RowCurrent` flag, `EffectiveDate`, and `ExpirationDate`. Existing current records are expired before new versions are inserted.

Tables are processed in parallel using `ThreadPoolExecutor` with configurable thread counts.

### Automated Data Quality (DQX)

A metadata-driven DQ engine where rules are defined in a configuration table and dynamically compiled into DQX YAML at runtime.

**Flow:**
1. DQ metadata table stores rule definitions (function, columns, criticality, schedule)
2. `generate_yaml()` compiles metadata rows into DQX-compatible check definitions
3. `DQEngine.apply_checks_by_metadata()` evaluates rules against source data
4. `parse_results()` extracts the DQX `_errors` column into structured output
5. Results written as both **granular** (row-level natural keys) and **aggregate** (error rates)

**Additional features:**
- Monthly true-up snapshots (first-of-month full-table evaluation)
- SCD-2 versioning on the rule metadata itself
- Bulk insert with validation for onboarding new rules

### Statistical Anomaly Detection

Automated profiling using a 2-year rolling window bucketed into weekly intervals:

1. Compute historical mean and standard deviation per entity per metric
2. Set bounds at mean +/- 1 standard deviation
3. Compare current period values against bounds
4. Flag entities outside expected range

Eliminates the need for manually defined thresholds across hundreds of entities.

### Master/Child ADF Orchestration

Each source has a master pipeline following a standardized sequence: eligibility check -> logging -> ingestion -> ODS merge -> DQ -> CDM transform -> DQ -> logging. The pattern uses:

- **Stored procedure gating** to prevent concurrent runs
- **Execute Pipeline** activities to call shared DQ pipelines
- **Parameterized everything** -- same pipeline code deploys across dev/test/prod
- **Error handling** with separate success/failure logging paths

---

## Design Decisions

See [`docs/architecture.md`](docs/architecture.md) for detailed rationale on:

- Why metadata-driven over hardcoded pipelines
- Delta Lake as the unified storage layer
- SCD-2 trade-offs (storage vs. query complexity)
- DQX integration approach
- Environment parity via parameterization
- Parallel processing strategy

---

## License

CC BY-NC 4.0
