# Databricks notebook source
# MAGIC %md
# MAGIC # Run the whole Phase 3 pipeline in order
# MAGIC Each stage runs as its own notebook run, so a failure tells you exactly which stage broke.
# MAGIC Set `start_at` to resume from a later stage (for example `05` after fixing a model setting).

# COMMAND ----------

dbutils.widgets.text("start_at", "01")
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "eas587")
START = dbutils.widgets.get("start_at")
ARGS = {"catalog": dbutils.widgets.get("catalog"), "schema": dbutils.widgets.get("schema")}

STAGES = [
    ("01", "./01_bronze_ingest/01_bronze_ingest"),
    ("02", "./02_silver_clean/02_silver_clean"),
    ("03", "./03_gold_build/03_gold_build"),
    ("04", "./04_secondary_data/04_secondary_weather"),
    ("05", "./05_modeling/05_modeling"),
    ("06", "./06_ai_query/06_ai_query"),
    ("07", "./07_use_cases/07_use_cases"),
    ("08", "./08_dashboard_results_story/08_results_story"),
]

# COMMAND ----------

import time
for code, path in STAGES:
    if code < START:
        continue
    t0 = time.time()
    print(f"running {code} {path} ...")
    dbutils.notebook.run(path, 3 * 60 * 60, ARGS)
    print(f"   done in {(time.time() - t0) / 60:.1f} min")
