-- ============================================================================
-- Metadata-Driven Stored Procedures
-- SQL Server procedures supporting pipeline orchestration and ETL operations
-- ============================================================================

-- ---------------------------------------------------------------------------
-- uspRunAdfPipeline: Pipeline execution eligibility check
-- Called by ADF master pipelines before executing. Returns RunPipeline=1
-- if the pipeline is enabled and not already running.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE [dbo].[uspRunAdfPipeline]
    @PipelineName VARCHAR(200)
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @IsEnabled BIT;
    DECLARE @IsRunning BIT = 0;

    -- Check if pipeline is enabled
    SELECT @IsEnabled = is_enabled
    FROM dbo.pipeline_run_control WITH (NOLOCK)
    WHERE pipeline_name = @PipelineName;

    -- Check if already running (no end_time on most recent run)
    IF EXISTS (
        SELECT 1
        FROM dbo.pipeline_run_log WITH (NOLOCK)
        WHERE pipeline_name = @PipelineName
          AND status = 'Started'
          AND end_time IS NULL
          AND start_time > DATEADD(HOUR, -24, GETDATE())
    )
        SET @IsRunning = 1;

    SELECT CASE
        WHEN @IsEnabled = 1 AND @IsRunning = 0 THEN 1
        ELSE 0
    END AS RunPipeline;
END;
GO

-- ---------------------------------------------------------------------------
-- uspDataSourceStartLoadLog: Log pipeline start
-- Called at the beginning of each master pipeline execution.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE [dbo].[uspDataSourceStartLoadLog]
    @DataSource     VARCHAR(100),
    @DataSchema     VARCHAR(100),
    @RunBatchId     VARCHAR(100) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO dbo.pipeline_run_log (run_batch_id, pipeline_name, data_source, data_schema, status, start_time)
    VALUES (
        ISNULL(@RunBatchId, NEWID()),
        @DataSchema + '-Master',
        @DataSource,
        @DataSchema,
        'Started',
        GETDATE()
    );
END;
GO

-- ---------------------------------------------------------------------------
-- uspDataSourceEndLoadLog: Log pipeline completion
-- Called at the end of each master pipeline execution.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE [dbo].[uspDataSourceEndLoadLog]
    @DataSource     VARCHAR(100),
    @DataSchema     VARCHAR(100),
    @Status         VARCHAR(50),
    @RecordsProcessed BIGINT = NULL,
    @ErrorMessage   NVARCHAR(MAX) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE dbo.pipeline_run_log
    SET status = @Status,
        end_time = GETDATE(),
        records_processed = @RecordsProcessed,
        error_message = @ErrorMessage
    WHERE data_source = @DataSource
      AND data_schema = @DataSchema
      AND status = 'Started'
      AND end_time IS NULL;

    -- Update last successful run timestamp
    IF @Status = 'Completed'
    BEGIN
        UPDATE dbo.pipeline_run_control
        SET last_successful_run = GETDATE()
        WHERE pipeline_name = @DataSchema + '-Master';
    END;
END;
GO

-- ---------------------------------------------------------------------------
-- uspGetEtlDataRun: Retrieve ETL table configs for a source
-- Returns the list of tables and their high-watermark dates for processing.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE [dbo].[uspGetEtlDataRun]
    @Source VARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;

    -- Populate working table with current HWM data
    DELETE FROM dbo.data_extracts WHERE data_source = @Source;

    INSERT INTO dbo.data_extracts (entity, data_source, target_type, load_type, max_load_date, data_process, high_watermark_id)
    SELECT
        m.entity,
        m.source,
        m.target_schema,
        m.refresh_type,
        m.max_load_date,
        '1',
        m.source_table_id
    FROM metadata.ods_etl_metadata m WITH (NOLOCK)
    WHERE m.source = @Source
      AND m.is_active = 1;

    SELECT * FROM dbo.data_extracts WHERE data_source = @Source AND data_process = '1';
END;
GO

-- ---------------------------------------------------------------------------
-- uspGetBlobStorageDetails: Retrieve ADLS connection metadata
-- Resolves environment-specific storage account names using server name.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE [metadata].[uspGetBlobStorageDetails]
    @BlobStorageName VARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;

    SELECT
        CASE @@SERVERNAME
            WHEN 'platform-dev-sql' THEN REPLACE(blob_storage_account, 'Env', 'dev')
            WHEN 'platform-test-sql' THEN REPLACE(blob_storage_account, 'Env', 'test')
            WHEN 'platform-prod-sql' THEN REPLACE(blob_storage_account, 'Env', 'prod')
        END AS blob_storage_account,
        keyvault_name,
        container_name,
        gen2_url
    FROM metadata.blob_storage WITH (NOLOCK)
    WHERE blob_storage_name = @BlobStorageName
      AND is_active = 1;
END;
GO

-- ---------------------------------------------------------------------------
-- uspGetDataRights: Retrieve data access rights for a source/entity
-- Used by the ETL framework to apply row-level security filtering.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE [dbo].[uspGetDataRights]
    @Source      VARCHAR(100),
    @Entity      VARCHAR(200) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    SELECT
        source,
        entity,
        filter_column,
        filter_values,
        access_level
    FROM dbo.data_rights WITH (NOLOCK)
    WHERE source = @Source
      AND (@Entity IS NULL OR entity = @Entity)
      AND is_active = 1;
END;
GO
