# Databricks notebook source
# MAGIC %md
# MAGIC # ETL Merge Master
# MAGIC Metadata-driven ETL orchestrator that reads source configuration from SQL Server,
# MAGIC resolves high-watermark dates, and dispatches parallel child notebooks for each table.

# COMMAND ----------

# MAGIC %run "./etl_merge_child"

# COMMAND ----------

# Parameters from ADF pipeline
dbutils.widgets.text("RunBatchId", "")
dbutils.widgets.text("PipelineName", "")
dbutils.widgets.text("SP_Output", "")
dbutils.widgets.text("Source", "")
dbutils.widgets.text("Retries", "")
dbutils.widgets.text("ThreadCount", "")

run_batch_id = dbutils.widgets.get("RunBatchId")
pipeline_name = dbutils.widgets.get("PipelineName")
param_str = dbutils.widgets.get("SP_Output")
source = dbutils.widgets.get("Source")
tries = int(dbutils.widgets.get("Retries")) + 1

try:
    threads = int(dbutils.widgets.get("ThreadCount"))
except:
    threads = 6

# COMMAND ----------

import json
from datetime import datetime
from dateutil.relativedelta import relativedelta

def get_end_date_for_load(days_add):
    """Calculate end date for data load window."""
    return (datetime.now() + relativedelta(days=days_add)).strftime('%Y-%m-%d') + 'T00:00:00'


# COMMAND ----------

# Resolve source configuration from metadata
# If Source param is provided, query the ETL run metadata stored procedure
# to get the list of tables and their high-watermark dates

if source and len(source) > 0:
    query = "SET NOCOUNT ON; EXEC dbo.uspGetEtlDataRun ?; SET NOCOUNT OFF"
    run_sql_query(query, scope_name, secret_key, tbl='data_extracts', querytype='selectproc', params=source)

    hwm_sql = f"""
        SELECT
            entity,
            data_source,
            target_type,
            CAST(MIN(max_load_date) AS DATE) AS max_load_date
        FROM data_extracts
        WHERE data_process = '1'
          AND LEFT(entity, 1) = '{param_str}'
        GROUP BY entity, data_source, target_type
    """
    df = spark.sql(hwm_sql)
    sp_params = df.toJSON().map(json.loads).collect()
else:
    sp_params = json.loads(param_str)

# COMMAND ----------

# Read source-level ETL configuration
# Controls: column separator, source format, load type, target path, etc.

source_config = None
if source and len(source) > 0:
    sql = f"SELECT * FROM etl_metadata.ods_etl_sources WHERE source = '{source}'"
    meta_source = spark.sql(sql)

    if meta_source.rdd.isEmpty():
        dbutils.notebook.exit(f"Invalid source: {source}")

    source_config = {
        "column_separator": meta_source.first().ColumnSeparator,
        "source_format": meta_source.first().SourceFormat,
        "load_type_level": meta_source.first().LoadTypeLevel if hasattr(meta_source.first(), 'LoadTypeLevel') else '',
    }

# COMMAND ----------

# Dispatch child notebooks in parallel using ThreadPoolExecutor
# Each child handles one table: read source -> apply SCD logic -> merge into ODS

from concurrent.futures import ThreadPoolExecutor, as_completed

def process_table(table_config):
    """Run child notebook for a single table."""
    try:
        result = dbutils.notebook.run(
            "./etl_merge_child",
            timeout_seconds=3600,
            arguments={
                "RunBatchId": run_batch_id,
                "Source": source,
                "TableConfig": json.dumps(table_config),
            }
        )
        return {"table": table_config.get("entity", "unknown"), "status": "success", "result": result}
    except Exception as e:
        return {"table": table_config.get("entity", "unknown"), "status": "failed", "error": str(e)}

results = []
with ThreadPoolExecutor(max_workers=threads) as executor:
    futures = {executor.submit(process_table, cfg): cfg for cfg in sp_params}
    for future in as_completed(futures):
        results.append(future.result())

# COMMAND ----------

# Summary
succeeded = [r for r in results if r["status"] == "success"]
failed = [r for r in results if r["status"] == "failed"]

print(f"Completed: {len(succeeded)} succeeded, {len(failed)} failed")
for f in failed:
    print(f"  FAILED: {f['table']} - {f['error']}")

if failed and tries > 1:
    dbutils.notebook.exit(f"RETRY: {len(failed)} tables failed")
elif failed:
    dbutils.notebook.exit(f"FAILED: {len(failed)} tables failed after all retries")
else:
    dbutils.notebook.exit("SUCCESS")
