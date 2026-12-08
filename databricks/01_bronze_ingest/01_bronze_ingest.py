# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze ingest: raw BTS On-Time Performance (2024) into Delta
# MAGIC
# MAGIC **Input:** the 12 monthly `On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_2024_M.csv`
# MAGIC files uploaded to the volume folder `/Volumes/<catalog>/<schema>/raw/bts/`.
# MAGIC
# MAGIC **Output:** `bronze_ontime` (every row and every column exactly as BTS sent it, stored as strings,
# MAGIC plus three lineage columns) and `bronze_ingest_log` (row count per file).
# MAGIC
# MAGIC Bronze is deliberately "dumb": no casting, no filtering, no de-duplication. If a later cleaning
# MAGIC decision turns out to be wrong, we can rebuild Silver from Bronze without going back to BTS.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

from pyspark.sql import functions as F

files = [f for f in (dbutils.fs.ls(BTS_DIR) if IS_DATABRICKS else
                     [type("F", (), {"path": os.path.join(BTS_DIR, x), "name": x, "size": os.path.getsize(os.path.join(BTS_DIR, x))})
                      for x in sorted(os.listdir(BTS_DIR))])
         if f.name.lower().endswith(".csv")]
print(f"{len(files)} CSV files in {BTS_DIR}")
for f in files:
    print(f"  {f.name}  {f.size / 1e6:,.1f} MB")
assert len(files) > 0, "Upload the BTS monthly CSVs to the bts/ folder of the volume first (see README)."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read every file as strings
# MAGIC `inferSchema` is off on purpose. Inference would scan the data twice and could silently turn
# MAGIC values like `0740` (a time) into `740`. Silver does the typing with explicit rules instead.
# MAGIC BTS ends every line with a trailing comma, which Spark reads as an empty extra column named
# MAGIC `_c<N>`; we drop it here because it carries no data.

# COMMAND ----------

raw = (spark.read
       .option("header", True)
       .option("inferSchema", False)
       .option("quote", '"')
       .option("escape", '"')
       .csv(BTS_DIR)
       .select("*", F.col("_metadata.file_name").alias("_source_file")))

junk = [c for c in raw.columns if c.startswith("_c")]
bronze = (raw.drop(*junk)
          .withColumn("_ingest_ts", F.current_timestamp())
          .withColumn("_source_month", F.col("Month").cast("int")))
print(f"columns kept: {len(bronze.columns)} (dropped empty trailing columns: {junk})")

# COMMAND ----------

save(bronze, "bronze_ontime", partition_by="_source_month")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest log and sanity checks
# MAGIC Phase 2 counted **7,079,061** raw rows for 2024. The Bronze total should match it exactly,
# MAGIC because Bronze drops nothing.

# COMMAND ----------

b = spark.table(T("bronze_ontime"))
log_df = (b.groupBy("_source_file")
          .agg(F.count("*").alias("rows"),
               F.min("FlightDate").alias("first_date"),
               F.max("FlightDate").alias("last_date"),
               F.countDistinct("Reporting_Airline").alias("carriers"))
          .orderBy("first_date"))
save(log_df, "bronze_ingest_log")
show(log_df)

total = b.count()
print(f"Bronze total rows: {total:,}   (Phase 2 raw count: 7,079,061)")
print(f"Columns: {len(b.columns)}")

# COMMAND ----------

# Quick structural profile of the columns the project actually uses: null share as raw strings.
USED = ["FlightDate", "Reporting_Airline", "Tail_Number", "Origin", "Dest", "CRSDepTime", "DepTime",
        "DepDelay", "ArrDelay", "Cancelled", "Diverted", "CarrierDelay", "WeatherDelay", "NASDelay",
        "SecurityDelay", "LateAircraftDelay"]
prof = b.select([(F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)) / F.count("*"))
                 .alias(c) for c in USED])
show(prof)
