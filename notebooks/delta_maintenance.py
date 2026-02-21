# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake Maintenance
# MAGIC Scheduled maintenance operations for Delta tables: OPTIMIZE, VACUUM, Z-ORDER.
# MAGIC Reads table inventory from metadata and applies maintenance per configuration.

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schemas", "ods,cdm,analytics")
dbutils.widgets.text("vacuum_retention_hours", "168")

catalog = dbutils.widgets.get("catalog")
schemas = dbutils.widgets.get("schemas").split(",")
vacuum_hours = int(dbutils.widgets.get("vacuum_retention_hours"))

# COMMAND ----------

def get_delta_tables(catalog, schema):
    """List all Delta tables in a schema."""
    tables = spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()
    return [f"{catalog}.{schema}.{row['tableName']}" for row in tables]


def optimize_table(table_ref, z_order_cols=None):
    """
    Run OPTIMIZE on a Delta table with optional Z-ORDER.
    Z-ORDER improves query performance by co-locating related data.
    """
    if z_order_cols:
        cols = ", ".join(z_order_cols)
        spark.sql(f"OPTIMIZE {table_ref} ZORDER BY ({cols})")
        print(f"  OPTIMIZE + ZORDER ({cols}): {table_ref}")
    else:
        spark.sql(f"OPTIMIZE {table_ref}")
        print(f"  OPTIMIZE: {table_ref}")


def vacuum_table(table_ref, retention_hours):
    """
    Remove old file versions beyond the retention period.
    Default retention: 168 hours (7 days).
    """
    spark.sql(f"VACUUM {table_ref} RETAIN {retention_hours} HOURS")
    print(f"  VACUUM ({retention_hours}h): {table_ref}")


def analyze_table(table_ref):
    """Compute table statistics for query optimizer."""
    spark.sql(f"ANALYZE TABLE {table_ref} COMPUTE STATISTICS")
    print(f"  ANALYZE: {table_ref}")

# COMMAND ----------

# Z-ORDER configuration per table (customize per environment)
# Tables not listed here get OPTIMIZE only (no Z-ORDER)
ZORDER_CONFIG = {
    "orders": ["order_date", "customer_id"],
    "transactions": ["transaction_date", "account_id"],
    "events": ["event_date", "entity_id"],
}

# COMMAND ----------

# Execute maintenance across all configured schemas
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

print(f"Delta Maintenance started at {datetime.now()}")
print(f"Schemas: {schemas}")
print(f"Vacuum retention: {vacuum_hours} hours")
print("=" * 60)

for schema in schemas:
    schema = schema.strip()
    tables = get_delta_tables(catalog, schema)
    print(f"\nSchema: {catalog}.{schema} ({len(tables)} tables)")

    for table_ref in tables:
        table_name = table_ref.split(".")[-1]
        try:
            z_order_cols = ZORDER_CONFIG.get(table_name, None)
            optimize_table(table_ref, z_order_cols)
            vacuum_table(table_ref, vacuum_hours)
        except Exception as e:
            print(f"  ERROR on {table_ref}: {e}")

print(f"\nMaintenance completed at {datetime.now()}")
