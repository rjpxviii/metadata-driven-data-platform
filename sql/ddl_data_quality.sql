-- ============================================================================
-- Data Quality Tables (Delta Lake / Databricks SQL)
-- Unity Catalog: {catalog}.dataquality schema
-- ============================================================================

-- ---------------------------------------------------------------------------
-- DQ Run Metadata: Rule definitions with SCD-2 versioning
-- Each row defines a single DQ check to be applied against a table
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dataquality.data_quality_run_metadata (
    env                 STRING NOT NULL,
    meta_key            STRING NOT NULL,          -- Composite key for version tracking
    source              STRING NOT NULL,
    data_layer          STRING NOT NULL,           -- ods, cdm, analytics
    catalog_name        STRING NOT NULL,
    schema_name         STRING NOT NULL,
    table_name          STRING NOT NULL,
    table_key           STRING NOT NULL,           -- Natural key column(s) for result linkage
    check_name          STRING NOT NULL,           -- Unique rule identifier
    check_description   STRING NOT NULL,
    check_function      STRING NOT NULL,           -- DQX function: is_not_null, sql_expression, etc.
    check_criticality   STRING NOT NULL,           -- error or warn
    check_filter        STRING,                    -- Optional row filter before check
    check_function_args STRING NOT NULL,           -- Python dict literal for DQX arguments
    check_col_names     STRING NOT NULL,           -- Comma-separated target columns (empty = all)
    dimension           STRING NOT NULL,           -- completeness, validity, consistency, etc.
    rule_version        INT NOT NULL,              -- SCD-2 version number
    schedule            STRING NOT NULL,           -- daily, weekly, monthly
    createddate         TIMESTAMP NOT NULL,
    lastmodifieddate    TIMESTAMP NOT NULL,
    to_run              INTEGER NOT NULL,           -- 1 = active, 0 = disabled
    is_current          BOOLEAN,                   -- SCD-2 current flag
    rule_type           STRING                     -- Rule category for routing
) USING DELTA;

-- ---------------------------------------------------------------------------
-- Granular Results: Row-level DQ failures with affected natural keys
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dataquality.granular_data_quality_results (
    env                 STRING NOT NULL,
    run_date            DATE NOT NULL,
    source              STRING NOT NULL,
    schema_name         STRING NOT NULL,
    table_name          STRING NOT NULL,
    business_rule       STRING NOT NULL,
    natural_keys        ARRAY<STRING>,             -- List of failing record keys (capped at 900)
    rule_type           STRING
) USING DELTA;

-- ---------------------------------------------------------------------------
-- Aggregate Results: Table-level DQ metrics per rule
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dataquality.agg_data_quality_results (
    env                 STRING NOT NULL,
    run_date            DATE NOT NULL,
    source              STRING NOT NULL,
    schema_name         STRING NOT NULL,
    table_name          STRING NOT NULL,
    business_rule       STRING NOT NULL,
    number_of_affected_records BIGINT,
    total_records       BIGINT,
    error_rate          DOUBLE,                    -- affected / total
    rule_type           STRING
) USING DELTA;

-- ---------------------------------------------------------------------------
-- Monthly Snapshot: Full-table DQ metrics captured on first of each month
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dataquality.monthly_snapshot_results (
    env                 STRING NOT NULL,
    run_date            DATE NOT NULL,
    source              STRING NOT NULL,
    schema_name         STRING NOT NULL,
    table_name          STRING NOT NULL,
    business_rule       STRING NOT NULL,
    number_of_affected_records BIGINT,
    total_records       BIGINT,
    error_rate          DOUBLE,
    rule_type           STRING
) USING DELTA;

-- ---------------------------------------------------------------------------
-- Statistical Profiling: Per-entity metric bounds and current values
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dataquality.statistical_entity_profiling (
    entity_id           STRING NOT NULL,
    entity_name         STRING,
    latest_weekly_date  DATE,
    event_count_current         INT,
    event_count_lower_limit     DOUBLE,
    event_count_upper_limit     DOUBLE,
    revenue_count_current       DOUBLE,
    revenue_count_lower_limit   DOUBLE,
    revenue_count_upper_limit   DOUBLE
) USING DELTA;
