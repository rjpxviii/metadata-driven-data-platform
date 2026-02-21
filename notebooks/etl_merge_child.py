# Databricks notebook source
# MAGIC %md
# MAGIC # ETL Merge Child
# MAGIC Processes a single table: reads from source, applies SCD logic (Type 1 or Type 2),
# MAGIC and merges into the ODS Delta Lake layer using high-watermark incremental loading.

# COMMAND ----------

import json
from datetime import datetime
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# Parameters from master notebook
dbutils.widgets.text("RunBatchId", "")
dbutils.widgets.text("Source", "")
dbutils.widgets.text("TableConfig", "")

run_batch_id = dbutils.widgets.get("RunBatchId")
source = dbutils.widgets.get("Source")
table_config = json.loads(dbutils.widgets.get("TableConfig"))

entity = table_config.get("entity", "")
load_type = table_config.get("load_type", "Incremental")
max_load_date = table_config.get("max_load_date", None)
scd_type = table_config.get("scd_type", 1)

# COMMAND ----------

def get_etl_metadata(entity, source, catalog):
    """
    Query ETL metadata table for table-level configuration.

    Returns dict with: natural_key, date_column, refresh_type, scd_type
    """
    df = (spark.read.table(f"{catalog}.etl_metadata.ods_etl_metadata")
          .select("natural_key", "date_column", "refresh_type", "scd_type")
          .filter(F.col("entity") == F.lit(entity))
          .filter(F.col("source").like(f"%{source}%"))
          .distinct()
          ).collect()[0]

    if df['refresh_type'] == 'Full':
        return None
    return df

# COMMAND ----------

def read_source_data(table_ref, max_load_date, date_column):
    """
    Read source data with optional high-watermark filter for incremental loads.
    """
    df = spark.read.table(table_ref)

    if max_load_date and date_column:
        df = df.filter(F.col(date_column) > F.lit(max_load_date))

    return df

# COMMAND ----------

def merge_scd_type1(source_df, target_table, natural_key_cols):
    """
    SCD Type 1: Upsert -- overwrite existing records, insert new ones.
    Uses Delta Lake MERGE for atomic upsert operations.
    """
    target = DeltaTable.forName(spark, target_table)
    merge_condition = " AND ".join([f"target.{col} = source.{col}" for col in natural_key_cols])

    (target.alias("target")
     .merge(source_df.alias("source"), merge_condition)
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())

# COMMAND ----------

def merge_scd_type2(source_df, target_table, natural_key_cols, date_column):
    """
    SCD Type 2: Versioned history with RowCurrent flag.
    1. Expire existing current records that have updates (set RowCurrent=0, set end date)
    2. Insert new versions with RowCurrent=1
    3. Insert brand new records with RowCurrent=1
    """
    target = DeltaTable.forName(spark, target_table)
    merge_condition = " AND ".join([f"target.{col} = source.{col}" for col in natural_key_cols])

    # Add SCD-2 columns to source
    source_df = (source_df
                 .withColumn("RowCurrent", F.lit(1))
                 .withColumn("EffectiveDate", F.current_timestamp())
                 .withColumn("ExpirationDate", F.lit(None).cast("timestamp")))

    # Step 1: Expire matching current records
    (target.alias("target")
     .merge(source_df.alias("source"), f"{merge_condition} AND target.RowCurrent = 1")
     .whenMatchedUpdate(set={
         "RowCurrent": F.lit(0),
         "ExpirationDate": F.current_timestamp()
     })
     .execute())

    # Step 2: Insert new versions
    (target.alias("target")
     .merge(source_df.alias("source"), f"{merge_condition} AND target.RowCurrent = 1")
     .whenNotMatchedInsertAll()
     .execute())

# COMMAND ----------

def update_high_watermark(entity, source, new_hwm, catalog):
    """
    Update the high-watermark date after successful processing.
    """
    spark.sql(f"""
        UPDATE {catalog}.etl_metadata.ods_etl_metadata
        SET max_load_date = '{new_hwm}',
            last_modified = current_timestamp()
        WHERE entity = '{entity}'
          AND source LIKE '%{source}%'
    """)

# COMMAND ----------

# Main execution
catalog = spark.conf.get("spark.catalog.name", "main")
target_table = f"{catalog}.ods.{entity}"

metadata = get_etl_metadata(entity, source, catalog)

if metadata is None:
    # Full refresh: truncate and reload
    source_df = read_source_data(f"{catalog}.raw.{entity}", None, None)
    source_df.write.mode("overwrite").saveAsTable(target_table)
else:
    natural_key_cols = [k.strip() for k in metadata['natural_key'].replace('[', '').replace(']', '').split(',')]
    date_column = metadata['date_column']

    source_df = read_source_data(f"{catalog}.raw.{entity}", max_load_date, date_column)
    record_count = source_df.count()

    if record_count > 0:
        if scd_type == 2:
            merge_scd_type2(source_df, target_table, natural_key_cols, date_column)
        else:
            merge_scd_type1(source_df, target_table, natural_key_cols)

        # Update high-watermark
        new_hwm = source_df.agg(F.max(date_column)).collect()[0][0]
        update_high_watermark(entity, source, str(new_hwm), catalog)

        print(f"Processed {record_count} records for {entity} (SCD Type {scd_type})")
    else:
        print(f"No new records for {entity}")

dbutils.notebook.exit(f"SUCCESS: {entity}")
