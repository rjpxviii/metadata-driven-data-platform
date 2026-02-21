# Databricks notebook source
# MAGIC %md
# MAGIC # DQ Metadata Record Insert
# MAGIC Manages DQ rule definitions with SCD-2 versioning on the metadata itself.
# MAGIC New rules are validated, assigned version numbers, and inserted with is_current=True.
# MAGIC Previous versions of the same rule are expired (is_current=False).

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType, TimestampType
from datetime import datetime

# COMMAND ----------

# Configuration
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("env", "dev")
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")

METADATA_TABLE = f"{catalog}.dataquality.data_quality_run_metadata"

# COMMAND ----------

def validate_rule(rule):
    """
    Validate a DQ rule definition before insertion.
    Raises ValueError if any required field is missing or invalid.
    """
    required_fields = [
        "source", "data_layer", "schema_name", "table_name",
        "check_name", "check_function", "check_criticality",
        "dimension", "schedule", "rule_type"
    ]

    for field in required_fields:
        if field not in rule or not rule[field]:
            raise ValueError(f"Missing required field: {field}")

    valid_criticalities = ["error", "warn"]
    if rule["check_criticality"] not in valid_criticalities:
        raise ValueError(f"Invalid criticality: {rule['check_criticality']}. Must be one of {valid_criticalities}")

    valid_layers = ["ods", "cdm", "analytics"]
    if rule["data_layer"] not in valid_layers:
        raise ValueError(f"Invalid data_layer: {rule['data_layer']}. Must be one of {valid_layers}")

    valid_schedules = ["daily", "weekly", "monthly"]
    if rule["schedule"] not in valid_schedules:
        raise ValueError(f"Invalid schedule: {rule['schedule']}. Must be one of {valid_schedules}")

    print(f"Validation passed for rule: {rule['check_name']}")

# COMMAND ----------

def generate_meta_key(rule):
    """
    Generate a deterministic meta_key for a rule based on its identity fields.
    Used to track versions of the same logical rule.
    """
    key_parts = [
        rule["source"],
        rule["data_layer"],
        rule["schema_name"],
        rule["table_name"],
        rule["check_name"],
    ]
    return "|".join(key_parts)

# COMMAND ----------

def get_next_version(meta_key):
    """Get the next version number for a rule by meta_key."""
    existing = (spark.read.table(METADATA_TABLE)
                .filter(F.col("meta_key") == meta_key)
                .agg(F.max("rule_version").alias("max_version"))
                .collect()[0]["max_version"])

    return (existing or 0) + 1

# COMMAND ----------

def expire_current_version(meta_key):
    """Set is_current=False on all existing versions of this rule."""
    spark.sql(f"""
        UPDATE {METADATA_TABLE}
        SET is_current = False,
            lastmodifieddate = current_timestamp()
        WHERE meta_key = '{meta_key}'
          AND is_current = True
    """)

# COMMAND ----------

def insert_rule(rule):
    """
    Insert a new DQ rule with SCD-2 versioning.

    1. Validate the rule
    2. Generate meta_key
    3. Expire previous current version
    4. Insert new version with is_current=True
    """
    validate_rule(rule)

    meta_key = generate_meta_key(rule)
    version = get_next_version(meta_key)

    # Expire old version
    expire_current_version(meta_key)

    # Build the new row
    now = datetime.now()
    new_row = spark.createDataFrame([{
        "env": env,
        "meta_key": meta_key,
        "source": rule["source"],
        "data_layer": rule["data_layer"],
        "catalog_name": rule.get("catalog_name", catalog),
        "schema_name": rule["schema_name"],
        "table_name": rule["table_name"],
        "table_key": rule.get("table_key", ""),
        "check_name": rule["check_name"],
        "check_description": rule.get("check_description", ""),
        "check_function": rule["check_function"],
        "check_criticality": rule["check_criticality"],
        "check_filter": rule.get("check_filter", None),
        "check_function_args": rule.get("check_function_args", ""),
        "check_col_names": rule.get("check_col_names", ""),
        "dimension": rule["dimension"],
        "rule_version": version,
        "schedule": rule["schedule"],
        "createddate": now,
        "lastmodifieddate": now,
        "to_run": rule.get("to_run", 1),
        "is_current": True,
        "rule_type": rule["rule_type"],
    }])

    new_row.write.mode("append").saveAsTable(METADATA_TABLE)
    print(f"Inserted rule '{rule['check_name']}' v{version} for {rule['source']}.{rule['table_name']}")

# COMMAND ----------

def bulk_insert_rules(rules):
    """Insert multiple rules in sequence with validation."""
    results = []
    for rule in rules:
        try:
            insert_rule(rule)
            results.append({"rule": rule["check_name"], "status": "success"})
        except Exception as e:
            results.append({"rule": rule.get("check_name", "unknown"), "status": "failed", "error": str(e)})

    succeeded = sum(1 for r in results if r["status"] == "success")
    failed = sum(1 for r in results if r["status"] == "failed")
    print(f"\nBulk insert complete: {succeeded} succeeded, {failed} failed")

    for r in results:
        if r["status"] == "failed":
            print(f"  FAILED: {r['rule']} - {r['error']}")

    return results

# COMMAND ----------

# Example usage:
# insert_rule({
#     "source": "source_a",
#     "data_layer": "ods",
#     "schema_name": "ods",
#     "table_name": "orders",
#     "check_name": "is_not_null_order_id",
#     "check_description": "Order ID must not be null",
#     "check_function": "is_not_null",
#     "check_criticality": "error",
#     "check_col_names": "order_id",
#     "check_function_args": "",
#     "dimension": "completeness",
#     "schedule": "daily",
#     "rule_type": "Engineering",
# })
