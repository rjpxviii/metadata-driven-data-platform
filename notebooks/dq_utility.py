# Databricks notebook source
# MAGIC %md
# MAGIC # DQ Utility Functions
# MAGIC Shared helper functions for the data quality framework:
# MAGIC metadata retrieval, YAML generation, result parsing, and output construction.

# COMMAND ----------

import ast
import yaml
import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, ArrayType,
    IntegerType, FloatType, DateType, BooleanType
)
from datetime import datetime

# COMMAND ----------

def get_columns(schema, prefix=None):
    """
    Recursively extract all column names from a DataFrame schema.
    Handles nested structs and arrays.

    Parameters:
        schema: Spark DataFrame schema
        prefix: dot-notation prefix for nested fields

    Returns:
        list of fully-qualified column names
    """
    fields = []
    for field in schema.fields:
        name = f"{prefix}.{field.name}" if prefix else field.name
        dtype = field.dataType

        if isinstance(dtype, ArrayType):
            dtype = dtype.elementType

        if isinstance(dtype, StructType):
            fields += get_columns(dtype, prefix=name)
        else:
            fields.append(name)

    return fields

# COMMAND ----------

def is_first_day_of_month(date_str):
    """Check if date is the first calendar day of the month."""
    return datetime.strptime(date_str, '%Y-%m-%d').day == 1


def is_first_day_of_quarter(date_str):
    """Check if date is the first calendar day of a quarter."""
    dt = datetime.strptime(date_str, '%Y-%m-%d')
    return dt.month in (1, 4, 7, 10) and dt.day == 1

# COMMAND ----------

def get_dq_metadata(table_name, data_layer, run_date, env, source, schedule, rule_type):
    """
    Load DQ rule metadata filtered by execution context.

    Parameters:
        table_name: fully-qualified metadata table reference (catalog.schema.table)
        data_layer: target data layer (ods, cdm, analytics)
        run_date: execution date (YYYY-MM-DD)
        env: environment (dev, test, prod)
        source: data source identifier
        schedule: run frequency (daily, weekly)
        rule_type: rule category filter

    Returns:
        Filtered DataFrame of DQ rule definitions
    """
    is_first_day_of_month_udf = F.udf(is_first_day_of_month, BooleanType())
    is_first_day_of_quarter_udf = F.udf(is_first_day_of_quarter, BooleanType())

    metadata_df = (spark.read.table(table_name)
                   .filter(
                       (F.col("data_layer") == data_layer) &
                       (F.col("to_run") == 1) &
                       (F.col("env") == env) &
                       (F.col("is_current") == True) &
                       (F.col("source") == source)))

    metadata_df = metadata_df.withColumn("run_date", F.lit(run_date))
    metadata_df = metadata_df.withColumn(
        "run_frequency_check",
        is_first_day_of_month_udf(metadata_df['run_date']) |
        is_first_day_of_quarter_udf(metadata_df['run_date'])
    )

    # Filter by schedule and rule_type
    if schedule == 'weekly':
        metadata_df = metadata_df.filter(
            (F.col("schedule") == 'weekly') &
            (F.col("rule_type") == rule_type)
        )
    elif schedule == 'daily':
        metadata_df = metadata_df.filter(
            ((F.col("schedule") == 'daily') & (F.col("rule_type") == rule_type)) |
            ((F.col("run_frequency_check") == True) & (~F.col("schedule").isin('weekly')))
        )

    return metadata_df

# COMMAND ----------

def generate_yaml(metadata_df):
    """
    Convert metadata rows into DQX-compatible YAML check definitions.

    Each row in the metadata table maps to one DQX check. The function groups
    checks by table_name and constructs the YAML structure DQX expects:
      - name, criticality, check.function, check.arguments

    Parameters:
        metadata_df: DataFrame of DQ rule metadata

    Returns:
        dict: {table_name: [list of DQX YAML check dicts]}
    """
    rules_list = metadata_df.collect()
    dq_yaml = {}

    for row in rules_list:
        table_name = f"{row['catalog_name']}.{row['schema_name']}.{row['table_name']}"

        # Resolve target columns
        if not row['check_col_names']:
            table_df = spark.read.table(table_name)
            col_names = get_columns(table_df.schema)
        else:
            col_names = [c.strip() for c in row['check_col_names'].split(',')]

        # Parse function arguments
        if row['check_function_args'] == '':
            arguments_dict = {}
        else:
            arguments_dict = ast.literal_eval(row['check_function_args'])

        # Add column references (skip for sql_expression which handles its own)
        if row['check_function'] != 'sql_expression':
            if len(col_names) == 1:
                arguments_dict['column'] = col_names[0]
            else:
                arguments_dict['columns'] = col_names

        # Build DQX YAML entry
        dqx_yml = {
            "name": row['check_name'],
            "criticality": row['check_criticality'],
            "check": {
                "function": row['check_function'],
                "arguments": arguments_dict
            }
        }

        try:
            dq_yaml[row['table_name']].append(dqx_yml)
        except KeyError:
            dq_yaml[row['table_name']] = [dqx_yml]

    return dq_yaml

# COMMAND ----------

def get_etl_metadata(data_layer, table, source, catalog):
    """
    Query ETL metadata for SCD-2 configuration of an ODS table.

    Returns:
        dict with keys: natural_key, date_column, refresh_type, scd_type
        None if table is full-refresh
    """
    df = (spark.read.table(f"{catalog}.etl_metadata.ods_etl_metadata")
          .select("natural_key", "date_column", "refresh_type", "scd_type")
          .filter(F.col("entity") == F.lit(table))
          .filter(F.col("source").like(f"%{source}%"))
          .distinct()
          ).collect()[0]

    if df['refresh_type'] == 'Full':
        return None
    return df

# COMMAND ----------

def get_source_data(date_column, scd_type, table_name, best_col, data_layer, run_date, true_up=False):
    """
    Read source data with appropriate filters for DQ evaluation.

    - ODS daily: filter to current batch by date_column
    - ODS true-up: filter to all records <= run_date
    - SCD-2 tables: filter to current records (RowCurrent=1)
    """
    df = spark.read.table(table_name)

    if data_layer == 'ods' and date_column and not true_up:
        df = df.filter(F.col(date_column).cast("date") == run_date)
    if data_layer == 'ods' and date_column and true_up:
        df = df.filter(F.col(date_column).cast("date") <= run_date)

    if scd_type == 2:
        df = df.filter(F.col(best_col) == 1)

    return df

# COMMAND ----------

def construct_natural_key(df, etl_metadata):
    """
    Create a composite natural_key column from the ETL metadata definition.
    Joins multiple key columns with '-' separator.
    """
    natural_key = etl_metadata['natural_key'].replace('[', '').replace(']', '')
    key_cols = [k.strip() for k in natural_key.split(',')]
    df = df.withColumn("natural_key", F.concat_ws("-", *key_cols))
    return df

# COMMAND ----------

def parse_results(results, source, schema_name, run_date, natural_key=None):
    """
    Parse the DQX _errors column into a structured results DataFrame.

    DQX adds an _errors array column containing check failures.
    This function explodes those errors into individual rows with:
    run_date, source, schema_name, table_name, natural_key, column, business_rule, message
    """
    if natural_key:
        df = (results
              .select("*", F.explode_outer(F.col("_errors")).alias("dq"))
              .select(
                  F.lit(run_date).cast('date').alias("run_date"),
                  F.lit(source).alias("source"),
                  F.lit(schema_name).alias("schema_name"),
                  "table_name",
                  F.col(natural_key).alias("natural_key"),
                  F.expr("dq.columns").alias("column"),
                  F.initcap(F.regexp_replace(F.expr("dq.name"), "_", " ")).alias("business_rule"),
                  F.expr("dq.message")))
    else:
        df = (results
              .select("*", F.explode_outer(F.col("_errors")).alias("dq"))
              .select(
                  F.lit(run_date).cast('date').alias("run_date"),
                  F.lit(source).alias("source"),
                  F.lit(schema_name).alias("schema_name"),
                  "table_name",
                  F.lit(None).alias("natural_key"),
                  F.expr("dq.columns").alias("column"),
                  F.initcap(F.regexp_replace(F.expr("dq.name"), "_", " ")).alias("business_rule"),
                  F.expr("dq.message")))

    return df.select("run_date", "source", "schema_name", "table_name",
                     "natural_key", "column", "business_rule", "message")

# COMMAND ----------

def construct_results(df, metadata_df, run_date, env, schedule):
    """
    Build granular and aggregate result DataFrames from parsed DQ results.

    Granular: per-rule list of affected natural keys (capped at 900 for storage)
    Aggregate: per-rule error counts and error rates
    """
    # Batch record counts per table
    agg_df = (df.groupBy("run_date", "source", "schema_name", "table_name")
              .agg(F.countDistinct("natural_key").alias("batch_record_count")))

    # Granular: group failures by rule, collect affected keys
    granular_df = (df
                   .filter(F.col("business_rule").isNotNull())
                   .groupBy("run_date", "source", "schema_name", "table_name", "business_rule")
                   .agg(F.collect_set("natural_key").alias("natural_keys")))

    # Ensure square DataFrame (all rules present even with 0 failures)
    base_df = (metadata_df
               .select("env",
                       F.lit(run_date).cast('date').alias('run_date'),
                       "source", "schema_name", "table_name",
                       F.col("check_name").alias("business_rule")))

    granular_df = (
        base_df.join(granular_df,
                     [F.lower(base_df[c]) == F.lower(granular_df[c])
                      for c in ["run_date", "source", "schema_name", "table_name", "business_rule"]],
                     "left")
        .select(base_df["*"], granular_df["natural_keys"]))

    granular_df = (granular_df
                   .join(agg_df, ["run_date", "source", "schema_name", "table_name"], "left")
                   .select(granular_df['*'],
                           F.coalesce(agg_df['batch_record_count'], F.lit(0)).alias("total_record_count")))

    granular_df = granular_df.withColumn("natural_keys", F.array_sort(F.col("natural_keys")))
    granular_df = granular_df.withColumn("env", F.lit(env))

    # Cap natural keys at 900 to avoid oversized rows
    granular_results = granular_df.select(
        "env", "run_date", "source", "schema_name", "table_name", "business_rule",
        F.when(F.size("natural_keys") > 1000, F.slice("natural_keys", 1, 900))
         .otherwise(F.col("natural_keys")).alias("natural_keys"))

    # Aggregate results: error counts and rates
    agg = granular_df.withColumn(
        "number_of_affected_records",
        F.when(F.size("natural_keys") == -1, F.lit(0).cast('bigint'))
         .otherwise(F.coalesce(F.size("natural_keys"), F.lit(0)).cast('bigint')))

    agg = agg.withColumn("error_rate",
                         F.round(F.try_divide(F.col("number_of_affected_records"),
                                              F.col("total_record_count")), 4))

    aggregate_results = agg.select(
        "env", "run_date", "source", "schema_name", "table_name", "business_rule",
        "number_of_affected_records", F.col("total_record_count").alias("total_records"), "error_rate")

    return granular_results, aggregate_results

# COMMAND ----------

def row_completeness(df):
    """
    Calculate row-level completeness: what percentage of columns have null values per record.
    """
    table_name = df.select("table_name").distinct().collect()[0]['table_name']
    schema = df.select("schema_name").distinct().collect()[0]['schema_name']
    source_df = spark.read.table(f"{schema}.{table_name}")
    num_columns = len(get_columns(source_df.schema))

    df = (df.groupBy(F.col("natural_key"))
          .agg(F.countDistinct("column").alias("incomplete_fields_count")))
    df = df.withColumn("total_number_of_columns_count", F.lit(num_columns))
    df = df.withColumn("incomplete_pct",
                       F.round(100.0 * (F.col("incomplete_fields_count") / F.col("total_number_of_columns_count")), 1))
    return df

# COMMAND ----------

def write_results(df, table):
    """Append results to Delta table."""
    df.write.mode("append").saveAsTable(table)
