# Databricks notebook source
# MAGIC %md
# MAGIC # Shared settings for every Phase 3 notebook
# MAGIC
# MAGIC Every stage notebook starts with `%run ../_common`, so the catalog, schema, volume paths and
# MAGIC a few helper functions are defined in exactly one place. If your workspace uses a different
# MAGIC catalog or schema, change the widgets once at the top of any notebook (or the defaults below).

# COMMAND ----------

import os

IS_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ

try:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("schema", "eas587")
    CATALOG = dbutils.widgets.get("catalog")
    SCHEMA = dbutils.widgets.get("schema")
except NameError:  # running outside Databricks (local test harness)
    CATALOG, SCHEMA = "workspace", "eas587"

if IS_DATABRICKS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
    RAW_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
    TABLE_FORMAT = "delta"
else:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA}")
    RAW_ROOT = os.environ.get("EAS587_RAW_ROOT", "/tmp/eas587_raw")
    TABLE_FORMAT = "parquet"

BTS_DIR = f"{RAW_ROOT}/bts"          # the 12 monthly On-Time CSVs go here
WEATHER_DIR = f"{RAW_ROOT}/weather"  # the NOAA GHCN-Daily station CSVs go here
SEED = 42


def T(name: str) -> str:
    """Fully qualified table name, e.g. T('silver_flights') -> workspace.eas587.silver_flights"""
    return f"{CATALOG}.{SCHEMA}.{name}" if IS_DATABRICKS else f"{SCHEMA}.{name}"


def save(df, name: str, partition_by=None, mode: str = "overwrite"):
    """Write a DataFrame as a managed table and print its row count."""
    w = df.write.format(TABLE_FORMAT).mode(mode).option("overwriteSchema", "true")
    if partition_by:
        w = w.partitionBy(partition_by)
    w.saveAsTable(T(name))
    n = spark.table(T(name)).count()
    print(f"saved {T(name)}: {n:,} rows")
    return n


def show(df, n: int = 20):
    """display() in Databricks, plain text locally."""
    try:
        display(df.limit(n) if hasattr(df, "limit") else df)
    except NameError:
        (df.show(n, truncate=False) if hasattr(df, "show") else print(df))


print(f"catalog={CATALOG} schema={SCHEMA} raw={RAW_ROOT} format={TABLE_FORMAT}")
