# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality Evaluator
# MAGIC Metadata-driven data quality engine built on Databricks Labs DQX.
# MAGIC Reads rule definitions from a metadata table, dynamically generates DQX YAML,
# MAGIC applies checks, and writes granular + aggregate results to Delta Lake.

# COMMAND ----------

# MAGIC %pip install databricks-labs-dqx==0.5.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run "./dq_utility"

# COMMAND ----------

from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.profiler.profiler import DQProfiler
from databricks.sdk import WorkspaceClient

import yaml
import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, explode, udf, concat, lit, concat_ws, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, BooleanType
from datetime import date, timedelta
from functools import reduce

# COMMAND ----------

class DataQualityEvaluator:
    """
    Metadata-driven data quality evaluation engine.

    Reads DQ rules from a metadata table, compiles them into DQX YAML format,
    applies checks against source data, and writes structured results.

    Supports:
    - Daily batch evaluation (filtered by high-watermark date)
    - Monthly true-up snapshots (full table scan)
    - Multiple rule types and schedules
    - Granular (row-level) and aggregate (table-level) result output
    """

    def __init__(self, workspace, data_layer, run_date, env, catalog, source, schedule, rule_type):
        self.profiler = DQProfiler(workspace)
        self.dq_engine = DQEngine(workspace)
        self.metadata_df = None
        self.run_date = run_date
        self.data_layer = data_layer
        self.schedule = schedule
        self.rule_type = rule_type
        self.env = env
        self.catalog = catalog
        self.source = source
        self.dq_results_schema = StructType([
            StructField("run_date", DateType(), False),
            StructField("source", StringType(), False),
            StructField("schema_name", StringType(), False),
            StructField("table_name", StringType(), False),
            StructField("natural_key", StringType(), True),
            StructField("column", StringType(), True),
            StructField("business_rule", StringType(), True),
            StructField("message", StringType(), True),
        ])
        self.dq_results = spark.createDataFrame([], self.dq_results_schema)
        self.snapshot_results = spark.createDataFrame([], self.dq_results_schema)

    def set_dq_metadata(self):
        """Load and filter the DQ rule metadata for this run."""
        self.metadata_df = get_dq_metadata(
            f"{self.catalog}.dataquality.data_quality_run_metadata",
            self.data_layer,
            self.run_date,
            self.env,
            self.source,
            self.schedule,
            self.rule_type
        ).filter(F.col("rule_type") == self.rule_type)

    def evaluate(self):
        """
        Main evaluation loop:
        1. Load metadata and generate DQX YAML
        2. For each table: read source data, apply DQX checks, parse errors
        3. On first-of-month: run true-up snapshot against full history
        4. Construct and write granular + aggregate results
        """
        self.set_dq_metadata()
        dq_yaml = generate_yaml(self.metadata_df)

        # Get distinct table configurations to evaluate
        rows = (self.metadata_df
                .filter(
                    (F.col("data_layer") == self.data_layer) &
                    (F.col("env") == self.env) &
                    (F.col("source") == self.source) &
                    (F.col("schedule") == self.schedule))
                .select("env", "data_layer", "source", "catalog_name",
                        "schema_name", "table_name", "table_key",
                        "schedule", "rule_type")
                .distinct()
                .collect())

        for row in rows:
            table_ref = f"{row['catalog_name']}.{row['schema_name']}.{row['table_name']}"
            check_yml = dq_yaml[row['table_name']]

            if row['data_layer'] == 'ods' and row['schedule'] == 'daily':
                # ODS daily: filter to current batch using ETL metadata
                etl_meta = get_etl_metadata(
                    row['data_layer'], row['table_name'],
                    row['source'], self.catalog
                )
                df = get_source_data(
                    etl_meta['date_column'], etl_meta['scd_type'],
                    table_ref, "RowCurrent", self.data_layer, self.run_date
                )
                df = construct_natural_key(df, etl_meta)

                # Monthly true-up: full scan on first of month
                if is_first_day_of_month(self.run_date):
                    df_trueup = get_source_data(
                        etl_meta['date_column'], etl_meta['scd_type'],
                        table_ref, "RowCurrent", self.data_layer,
                        self.run_date, true_up=True
                    )
                    df_trueup = construct_natural_key(df_trueup, etl_meta)
                    df_trueup = self.dq_engine.apply_checks_by_metadata(df_trueup, check_yml)
                    df_trueup = df_trueup.withColumn("table_name", F.lit(row['table_name']))
                    key_col = row['table_key'] if row['table_key'] else 'natural_key'
                    df_trueup = parse_results(df_trueup, row['source'], row['schema_name'], self.run_date, key_col)
                    self.snapshot_results = self.snapshot_results.unionByName(df_trueup)
            else:
                df = get_source_data(None, None, table_ref, "best", self.data_layer, self.run_date)

            # Apply DQX checks
            df = self.dq_engine.apply_checks_by_metadata(df, check_yml)
            df = df.withColumn("table_name", F.lit(row['table_name']))

            # Parse DQX _errors column into structured results
            key_col = row['table_key'] if row['table_key'] else 'natural_key'
            df = parse_results(df, row['source'], row['schema_name'], self.run_date, key_col)
            df = df.withColumn("column", concat_ws(',', col("column")))
            self.dq_results = self.dq_results.unionByName(df)

        # Construct granular and aggregate results
        granular_results, aggregate_results = construct_results(
            self.dq_results, self.metadata_df, self.run_date, self.env, self.schedule
        )
        granular_results = granular_results.withColumn("rule_type", F.lit(self.rule_type))
        aggregate_results = aggregate_results.withColumn("rule_type", F.lit(self.rule_type))

        # Write results
        write_results(granular_results, f"{self.catalog}.dataquality.granular_data_quality_results")
        write_results(aggregate_results, f"{self.catalog}.dataquality.agg_data_quality_results")

        # Monthly snapshot
        if is_first_day_of_month(self.run_date) and self.data_layer == 'ods':
            snap_granular, snap_aggregate = construct_results(
                self.snapshot_results, self.metadata_df, self.run_date, self.env, self.schedule
            )
            snap_granular = snap_granular.withColumn("rule_type", F.lit(self.rule_type))
            snap_aggregate = snap_aggregate.withColumn("rule_type", F.lit(self.rule_type))
            write_results(snap_aggregate, f"{self.catalog}.dataquality.monthly_snapshot_results")

# COMMAND ----------

# Entry point -- parameters from ADF via DQ pipeline
run_date = dbutils.widgets.get("run_date")
source = dbutils.widgets.get("source")
data_layer = dbutils.widgets.get("data_layer")
schedule = dbutils.widgets.get("schedule")
rule_type = dbutils.widgets.get("rule_type")
env = dbutils.widgets.get("env")
catalog = dbutils.widgets.get("catalog")

# Delegate to specialized sub-notebooks based on rule_type/schedule
if data_layer == 'analytics' and schedule == 'weekly' and rule_type == 'Statistical':
    dbutils.notebook.run(
        "./dq_statistical_profiling", timeout_seconds=500,
        arguments={"run_date": run_date, "catalog": catalog, "env": env}
    )
elif schedule == 'weekly' and rule_type == 'Entity Counts':
    dbutils.notebook.run(
        "./dq_entity_counts", timeout_seconds=500,
        arguments={"run_date": run_date, "catalog": catalog, "env": env}
    )

# Run main evaluation
ws = WorkspaceClient()
dq = DataQualityEvaluator(ws, data_layer, run_date, env, catalog, source, schedule, rule_type)
dq.evaluate()
