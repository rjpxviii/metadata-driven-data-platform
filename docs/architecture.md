# Architecture Decisions

## Overview

This document captures the key design decisions behind the metadata-driven data platform and the rationale for each.

## 1. Metadata-Driven Pipeline Design

**Decision:** All pipeline behavior is controlled by metadata tables rather than hardcoded logic.

**Rationale:** With 20+ data sources, hardcoding source-specific logic in each pipeline creates a maintenance burden that scales linearly with source count. A metadata-driven approach means adding a new source requires only inserting rows into configuration tables -- the same pipeline code handles all sources.

**Implementation:**
- `ods_etl_metadata` stores per-table config: natural keys, SCD type, HWM columns, refresh type
- `ods_etl_sources` stores per-source config: file format, storage paths, connection details
- `data_quality_run_metadata` stores DQ rules with their target tables, functions, and schedules
- ADF pipelines read these tables at runtime and pass parameters to Databricks notebooks

## 2. Master/Child Pipeline Pattern

**Decision:** Each source has a master ADF pipeline that orchestrates child pipelines and notebooks in a fixed sequence.

**Rationale:** Separating orchestration (ADF) from computation (Databricks) provides clear separation of concerns. ADF handles scheduling, dependency management, retry logic, and logging. Databricks handles the actual data processing.

**Sequence:**
1. Pipeline eligibility check (prevent concurrent runs)
2. Start logging
3. Ingestion (Autoloader or ADF copy activities)
4. ODS ETL Merge (HWM + SCD logic in Databricks)
5. Data quality evaluation (ODS layer)
6. CDM transformation (source-to-target mapping)
7. Data quality evaluation (CDM layer)
8. Completion logging

## 3. SCD-2 with High-Watermark Incremental Loading

**Decision:** ODS layer uses SCD Type 2 with `RowCurrent` flags and high-watermark date tracking for incremental loads.

**Rationale:** Many downstream analytics require historical state tracking (e.g., "what was the entity record on date X"). SCD-2 preserves this history while `RowCurrent` allows efficient querying of current state. High-watermark loading avoids reprocessing the entire dataset on each run.

**Trade-offs:**
- Storage: SCD-2 increases storage vs SCD-1, but Delta Lake's columnar compression mitigates this
- Complexity: The merge logic is more complex but is encapsulated in a single reusable notebook
- Query performance: `RowCurrent=1` filter is efficient with Z-ORDER optimization

## 4. Delta Lake as the Storage Layer

**Decision:** All data layers (raw, ODS, CDM, analytics) use Delta Lake on ADLS Gen2.

**Rationale:**
- ACID transactions for reliable upserts and SCD-2 merges
- Time travel for debugging and auditing
- Schema enforcement and evolution
- OPTIMIZE/VACUUM for storage management
- Z-ORDER for query performance optimization
- Native integration with Databricks and Spark

## 5. Databricks Labs DQX for Data Quality

**Decision:** Data quality checks use the DQX framework with metadata-driven rule definitions.

**Rationale:** DQX provides a declarative YAML-based rule definition format that maps cleanly to our metadata table structure. Rules are compiled from metadata at runtime, meaning new checks can be added without code changes. The framework produces a standardized `_errors` column that we parse into granular and aggregate results.

**Key design choices:**
- **Metadata-to-YAML compilation:** The `generate_yaml()` function dynamically builds DQX check definitions from metadata rows, supporting any DQX function (is_not_null, sql_expression, etc.)
- **Dual output:** Granular results (row-level with natural keys) for debugging, aggregate results (error rates) for dashboards
- **Monthly true-up:** First-of-month runs evaluate the entire table, not just the daily batch, to catch drift
- **SCD-2 on metadata:** DQ rules themselves are versioned, so rule changes are tracked over time

## 6. Statistical Profiling for Anomaly Detection

**Decision:** Weekly statistical bounds (mean +/- 1 std dev) over a 2-year rolling window for automated anomaly detection.

**Rationale:** Manual monitoring of 20+ sources across hundreds of metrics is not scalable. Statistical profiling automates the detection of unusual patterns (e.g., sudden drop in record counts, spikes in financial metrics) without requiring manually defined thresholds per entity.

**Approach:**
- Data is bucketed into weekly intervals aligned to Monday boundaries
- Historical mean and standard deviation computed per entity per metric
- Current week's value compared against bounds
- Entities outside bounds are flagged for review

## 7. Parallel Processing with ThreadPoolExecutor

**Decision:** The ETL merge master dispatches child notebooks in parallel using Python's `ThreadPoolExecutor`.

**Rationale:** Sources can have 50+ tables. Sequential processing would take hours. Parallel execution with configurable thread counts (default 6) reduces processing time significantly while staying within cluster resource limits.

## 8. Environment Parity via Parameterization

**Decision:** All environment-specific values (dev/test/prod) are resolved at runtime via parameters and stored procedure logic.

**Rationale:** The same pipeline code deploys to all environments. Environment differences (storage accounts, catalog names, connection strings) are resolved through:
- ADF parameters and global parameters
- SQL Server stored procedures that use `@@SERVERNAME` to resolve environment
- Databricks widgets that accept catalog/env parameters
- Azure Key Vault for secrets management
