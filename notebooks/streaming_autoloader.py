# Databricks notebook source
# MAGIC %md
# MAGIC # Structured Streaming Autoloader
# MAGIC Continuously ingests new files from ADLS Gen2 into Delta Lake using
# MAGIC Databricks Autoloader (cloudFiles). Supports schema inference,
# MAGIC checkpoint management, and multiple file formats.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

# COMMAND ----------

# Parameters
dbutils.widgets.text("source", "")
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("file_format", "csv")
dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("container", "")

source = dbutils.widgets.get("source")
catalog = dbutils.widgets.get("catalog")
file_format = dbutils.widgets.get("file_format")
storage_account = dbutils.widgets.get("storage_account")
container = dbutils.widgets.get("container")

# COMMAND ----------

# Paths
source_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/raw/{source}/"
checkpoint_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/_checkpoints/{source}/"
target_table = f"{catalog}.raw.{source}"

# COMMAND ----------

def create_autoloader_stream(source_path, file_format, checkpoint_path, target_table, schema=None):
    """
    Create a Structured Streaming job using Autoloader (cloudFiles).

    Features:
    - Automatic file discovery and tracking via checkpoint
    - Schema inference with evolution support
    - Rescue column for malformed data
    - Audit columns (ingestion timestamp, source file path)

    Parameters:
        source_path: ADLS path to monitor for new files
        file_format: csv, json, parquet, avro
        checkpoint_path: checkpoint location for exactly-once processing
        target_table: Delta table to write to
        schema: optional explicit schema (inferred if None)
    """
    reader = (spark.readStream
              .format("cloudFiles")
              .option("cloudFiles.format", file_format)
              .option("cloudFiles.inferColumnTypes", "true")
              .option("cloudFiles.schemaLocation", checkpoint_path)
              .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
              .option("rescuedDataColumn", "_rescued_data"))

    # Format-specific options
    if file_format == "csv":
        reader = (reader
                  .option("header", "true")
                  .option("multiLine", "true")
                  .option("escape", '"'))
    elif file_format == "json":
        reader = (reader
                  .option("multiLine", "true"))

    if schema:
        reader = reader.schema(schema)

    df = reader.load(source_path)

    # Add audit columns
    df = (df
          .withColumn("_ingestion_timestamp", F.current_timestamp())
          .withColumn("_source_file", F.input_file_name()))

    # Write to Delta
    query = (df.writeStream
             .format("delta")
             .outputMode("append")
             .option("checkpointLocation", checkpoint_path)
             .option("mergeSchema", "true")
             .trigger(availableNow=True)
             .toTable(target_table))

    return query

# COMMAND ----------

# Execute
query = create_autoloader_stream(source_path, file_format, checkpoint_path, target_table)
query.awaitTermination()
print(f"Autoloader completed for {source}")
