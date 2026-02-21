# Databricks notebook source
# MAGIC %md
# MAGIC # DQ Statistical Profiling
# MAGIC Automated anomaly detection using rolling historical windows.
# MAGIC Computes mean +/- 1 std dev bounds per entity per metric over a 2-year
# MAGIC weekly-bucketed window, then compares current period values against those bounds.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timedelta

# COMMAND ----------

# Parameters
run_date = dbutils.widgets.get("run_date")
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")

# COMMAND ----------

def adjust_to_monday(date_str):
    """Adjust a date to the most recent Monday."""
    date_obj = datetime.strptime(date_str, '%Y-%m-%d')
    delta = date_obj.isoweekday() - 1
    monday = date_obj - timedelta(days=delta)
    return monday.strftime('%Y-%m-%d')

# COMMAND ----------

def statistical_profiling(df, metric_name):
    """
    Compute statistical bounds for a metric using historical weekly data.

    For each entity:
    1. Calculate mean and std dev across all historical weekly buckets
    2. Set lower/upper bounds as mean +/- 1 std dev
    3. Get the most recent week's actual value
    4. Join bounds with current values for comparison

    Parameters:
        df: DataFrame with columns [entity_id, entity_name, weekly_bucket, total_{metric}_count]
        metric_name: name of the metric (used for column naming)

    Returns:
        DataFrame with current values and their statistical bounds
    """
    col_name = f"total_{metric_name}_count"

    # 1. Historical mean and standard deviation per entity
    stats_df = df.groupBy("entity_id").agg(
        F.avg(col_name).alias("mean"),
        F.stddev(col_name).alias("stddev")
    )

    # 2. Lower and upper bounds (mean +/- 1 std dev)
    bounds_df = (stats_df
                 .withColumn(f"{metric_name}_count_lower_limit", F.col("mean") - F.col("stddev"))
                 .withColumn(f"{metric_name}_count_upper_limit", F.col("mean") + F.col("stddev"))
                 .select("entity_id",
                         f"{metric_name}_count_lower_limit",
                         f"{metric_name}_count_upper_limit"))

    # 3. Get latest week's actual value using window function
    window_spec = Window.partitionBy("entity_id").orderBy(F.desc("weekly_bucket"))
    latest_df = (df
                 .withColumn("rank", F.row_number().over(window_spec))
                 .filter(F.col("rank") == 1)
                 .select("entity_id",
                         "entity_name",
                         F.col("weekly_bucket").alias("latest_weekly_date"),
                         F.col(col_name).alias(f"{metric_name}_count_current")))

    # 4. Join bounds with current values
    result_df = (bounds_df
                 .join(latest_df, "entity_id", "inner")
                 .select("entity_id", "entity_name", "latest_weekly_date",
                         f"{metric_name}_count_current",
                         f"{metric_name}_count_lower_limit",
                         f"{metric_name}_count_upper_limit"))

    return result_df

# COMMAND ----------

def build_weekly_bucketed_query(catalog, metric_expression, metric_alias, join_clause="", where_clause=""):
    """
    Generate a SQL query that buckets data into weekly intervals over a 2-year window.

    The query:
    1. Computes a 2-year lookback window anchored to Monday boundaries
    2. Assigns each record to a weekly bucket
    3. Aggregates the metric per entity per week

    Parameters:
        catalog: Unity Catalog name
        metric_expression: SQL expression for the metric to aggregate
        metric_alias: output column name for the aggregated metric
        join_clause: optional additional JOINs
        where_clause: optional additional WHERE filters
    """
    return f"""
    WITH date_params AS (
        SELECT
            DATE('{new_run_date}') AS end_date,
            DATE_SUB(
                ADD_MONTHS(DATE('{new_run_date}'), -24),
                (DAYOFWEEK(ADD_MONTHS(DATE('{new_run_date}'), -24)) - 2) % 7
            ) AS start_date
    ),
    filtered_data AS (
        SELECT
            t.entity_id,
            t.event_date,
            e.entity_name,
            {metric_expression} AS metric_value
        FROM {catalog}.analytics.fact_events t
        LEFT JOIN {catalog}.analytics.dim_entities e ON t.entity_id = e.entity_id
        {join_clause}
        WHERE t.event_date BETWEEN (SELECT start_date FROM date_params)
                               AND (SELECT end_date FROM date_params)
        {where_clause}
        GROUP BY t.entity_id, t.event_date, e.entity_name
    ),
    bucketed_data AS (
        SELECT
            entity_name,
            entity_id,
            DATE_ADD(
                DATE_SUB((SELECT start_date FROM date_params), 7),
                CAST(7 * FLOOR(DATEDIFF(event_date, DATE_SUB((SELECT start_date FROM date_params), 7)) / 7) AS INT)
            ) AS weekly_bucket,
            metric_value
        FROM filtered_data
    )
    SELECT
        entity_id,
        entity_name,
        weekly_bucket,
        SUM(metric_value) AS {metric_alias}
    FROM bucketed_data
    GROUP BY entity_id, entity_name, weekly_bucket
    ORDER BY entity_id, weekly_bucket
    """

# COMMAND ----------

# Ensure run_date is aligned to Monday
run_date = adjust_to_monday(run_date)
new_run_date = datetime.strptime(run_date, '%Y-%m-%d') - timedelta(days=7)

# COMMAND ----------

# Build weekly aggregations for each metric
# In production, each metric query would reference the appropriate fact/dim tables

event_count_sql = build_weekly_bucketed_query(
    catalog,
    metric_expression="COUNT(DISTINCT t.event_id)",
    metric_alias="total_event_count"
)
event_weekly_df = spark.sql(event_count_sql)

revenue_sql = build_weekly_bucketed_query(
    catalog,
    metric_expression="SUM(t.amount)",
    metric_alias="total_revenue_count"
)
revenue_weekly_df = spark.sql(revenue_sql)

# COMMAND ----------

# Apply statistical profiling to each metric
event_df = statistical_profiling(event_weekly_df, "event")
revenue_df = statistical_profiling(revenue_weekly_df, "revenue")

# Join all metric results
join_cols = ['entity_id', 'entity_name', 'latest_weekly_date']
result_df = event_df.join(revenue_df, on=join_cols, how='inner')

# COMMAND ----------

# Filter to current period and write results
result_df = result_df.filter(result_df['latest_weekly_date'] == new_run_date)
result_df.write.mode("overwrite").saveAsTable(f"{catalog}.dataquality.statistical_entity_profiling_{env}")

print(f"Statistical profiling complete for {result_df.count()} entities")
