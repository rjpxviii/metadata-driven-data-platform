-- ============================================================================
-- ETL Metadata and Logging Tables
-- SQL Server metadata database supporting the metadata-driven ETL framework
-- ============================================================================

-- ---------------------------------------------------------------------------
-- ODS ETL Metadata: Per-table configuration for incremental loading
-- Drives SCD type, natural key definition, high-watermark tracking
-- ---------------------------------------------------------------------------
CREATE TABLE metadata.ods_etl_metadata (
    source_table_id     INT IDENTITY(1,1) PRIMARY KEY,
    source              VARCHAR(100)    NOT NULL,
    entity              VARCHAR(200)    NOT NULL,
    natural_key         VARCHAR(500)    NOT NULL,     -- e.g. '[col1,col2]'
    date_column         VARCHAR(100)    NULL,          -- column used for HWM filtering
    refresh_type        VARCHAR(50)     NOT NULL,      -- 'Incremental' or 'Full'
    scd_type            INT             NOT NULL DEFAULT 1, -- 1 or 2
    max_load_date       DATETIME        NULL,          -- current high-watermark
    target_schema       VARCHAR(100)    NOT NULL DEFAULT 'ods',
    is_active           BIT             NOT NULL DEFAULT 1,
    created_date        DATETIME        NOT NULL DEFAULT GETDATE(),
    last_modified       DATETIME        NOT NULL DEFAULT GETDATE(),
    CONSTRAINT uq_etl_meta UNIQUE (source, entity)
);
GO

-- ---------------------------------------------------------------------------
-- ODS ETL Sources: Source-level configuration (format, connection, etc.)
-- ---------------------------------------------------------------------------
CREATE TABLE metadata.ods_etl_sources (
    source_id           INT IDENTITY(1,1) PRIMARY KEY,
    source              VARCHAR(100)    NOT NULL UNIQUE,
    source_format       VARCHAR(50)     NOT NULL DEFAULT 'parquet', -- csv, parquet, json, avro
    column_separator    VARCHAR(10)     NULL,
    load_type_level     VARCHAR(50)     NULL,
    storage_path        VARCHAR(500)    NULL,
    is_active           BIT             NOT NULL DEFAULT 1,
    created_date        DATETIME        NOT NULL DEFAULT GETDATE()
);
GO

-- ---------------------------------------------------------------------------
-- Pipeline Run Log: Tracks each ADF pipeline execution
-- ---------------------------------------------------------------------------
CREATE TABLE dbo.pipeline_run_log (
    log_id              BIGINT IDENTITY(1,1) PRIMARY KEY,
    run_batch_id        VARCHAR(100)    NOT NULL,
    pipeline_name       VARCHAR(200)    NOT NULL,
    data_source         VARCHAR(100)    NOT NULL,
    data_schema         VARCHAR(100)    NOT NULL,
    status              VARCHAR(50)     NOT NULL DEFAULT 'Started', -- Started, Completed, Failed
    start_time          DATETIME        NOT NULL DEFAULT GETDATE(),
    end_time            DATETIME        NULL,
    records_processed   BIGINT          NULL,
    error_message       NVARCHAR(MAX)   NULL
);
GO

CREATE INDEX ix_pipeline_run_log_batch ON dbo.pipeline_run_log (run_batch_id);
CREATE INDEX ix_pipeline_run_log_source ON dbo.pipeline_run_log (data_source, start_time);
GO

-- ---------------------------------------------------------------------------
-- Pipeline Run Control: Controls whether a pipeline should execute
-- ---------------------------------------------------------------------------
CREATE TABLE dbo.pipeline_run_control (
    control_id          INT IDENTITY(1,1) PRIMARY KEY,
    pipeline_name       VARCHAR(200)    NOT NULL UNIQUE,
    is_enabled          BIT             NOT NULL DEFAULT 1,
    last_successful_run DATETIME        NULL,
    run_frequency       VARCHAR(50)     NOT NULL DEFAULT 'daily',
    created_date        DATETIME        NOT NULL DEFAULT GETDATE()
);
GO

-- ---------------------------------------------------------------------------
-- Data Extracts: Working table for HWM-based ETL dispatch
-- ---------------------------------------------------------------------------
CREATE TABLE dbo.data_extracts (
    extract_id          BIGINT IDENTITY(1,1) PRIMARY KEY,
    entity              VARCHAR(200)    NOT NULL,
    data_source         VARCHAR(100)    NOT NULL,
    target_type         VARCHAR(50)     NOT NULL,
    load_type           VARCHAR(50)     NOT NULL,
    max_load_date       DATETIME        NULL,
    run_date            DATETIME        NULL,
    data_process        VARCHAR(10)     NOT NULL DEFAULT '0',
    high_watermark_id   BIGINT          NULL
);
GO

-- ---------------------------------------------------------------------------
-- Blob Storage Configuration: ADLS connection metadata
-- ---------------------------------------------------------------------------
CREATE TABLE metadata.blob_storage (
    blob_id             INT IDENTITY(1,1) PRIMARY KEY,
    blob_storage_name   VARCHAR(100)    NOT NULL UNIQUE,
    blob_storage_account VARCHAR(200)   NOT NULL,
    keyvault_name       VARCHAR(200)    NOT NULL,
    container_name      VARCHAR(200)    NOT NULL,
    gen2_url            VARCHAR(500)    NULL,
    is_active           BIT             NOT NULL DEFAULT 1
);
GO

-- ---------------------------------------------------------------------------
-- S2T Load History: Tracks source-to-target mapping file loads
-- ---------------------------------------------------------------------------
CREATE TABLE metadata.s2t_load_history (
    history_id          BIGINT IDENTITY(1,1) PRIMARY KEY,
    source_name         VARCHAR(100)    NOT NULL,
    mapping_path        VARCHAR(500)    NOT NULL,
    modification_time   VARCHAR(50)     NOT NULL,
    date_last_updated   DATETIME        NOT NULL DEFAULT GETDATE()
);
GO
