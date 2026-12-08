# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver clean: typed, validated, analysis-ready flights
# MAGIC
# MAGIC **Input:** `bronze_ontime` (from 01).
# MAGIC
# MAGIC **Outputs:**
# MAGIC - `silver_flights`: one row per completed flight (not cancelled, not diverted), typed and cleaned
# MAGIC - `silver_cancelled_diverted`: the flights set aside, kept because they still occupied schedule slots
# MAGIC - `silver_cleaning_stats`: per-month counts of what each rule removed or flagged
# MAGIC - `silver_validation`: per-month rule checks (should all be 0)
# MAGIC
# MAGIC This is a Spark port of the Phase 2 pandas cleaning (`src/data_cleaning.py`). The rules are the
# MAGIC same so the Phase 2 numbers can be reproduced: 7,079,061 raw rows, 113,814 cancelled or
# MAGIC diverted, 0 duplicates, 6,965,247 kept.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

b = spark.table(T("bronze_ontime"))

INT_COLS = ["Year", "Quarter", "Month", "DayofMonth", "DayOfWeek", "CRSDepTime", "DepTime",
            "CRSArrTime", "ArrTime"]
DBL_COLS = ["DepDelay", "DepDel15", "TaxiOut", "TaxiIn", "ArrDelay", "ArrDel15", "Cancelled",
            "Diverted", "CRSElapsedTime", "ActualElapsedTime", "Distance", "CarrierDelay",
            "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay"]
STR_COLS = ["Reporting_Airline", "Tail_Number", "Flight_Number_Reporting_Airline", "Origin",
            "OriginState", "OriginCityName", "Dest", "DestState", "DestCityName", "CancellationCode"]
CAUSES = ["CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay"]
DEDUP_KEY = ["FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin", "Dest",
             "CRSDepTime", "Tail_Number"]


def num(c, t):
    """Cast a raw string to a number; blanks become null instead of failing (ANSI mode is on)."""
    return F.expr(f"try_cast(nullif(trim(`{c}`), '') AS {t})").alias(c)


present = set(b.columns)
typed = b.select(
    # BTS has shipped both "2024-01-05" and "1/5/2024 12:00:00 AM"; accept either, never fail.
    F.expr("cast(coalesce(try_to_timestamp(FlightDate, 'yyyy-MM-dd'), "
           "try_to_timestamp(FlightDate, 'M/d/yyyy h:mm:ss a')) AS date)").alias("FlightDate"),
    *[num(c, "int") for c in INT_COLS if c in present],
    *[num(c, "double") for c in DBL_COLS if c in present],
    *[F.upper(F.trim(F.col(c))).alias(c) for c in STR_COLS if c in present],
)
# Placeholder tail numbers carry no aircraft identity, so the rotation features must skip them.
typed = typed.withColumn(
    "Tail_Number",
    F.when(F.col("Tail_Number").isin("", "UNKNOWN", "000000", "0"), None).otherwise(F.col("Tail_Number")))
typed = typed.dropna(subset=["FlightDate", "Origin", "Dest", "Reporting_Airline"])
typed = typed.fillna({"Cancelled": 0.0, "Diverted": 0.0})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Time helpers
# MAGIC BTS stores clock times as `hhmm` integers (1435 = 2:35 pm, 2400 = midnight). We convert them to
# MAGIC minutes after midnight so turn times between legs can be computed with plain subtraction.

# COMMAND ----------

def hhmm_to_min(c):
    v = F.when(F.col(c) == 2400, 0).otherwise(F.col(c))
    return (F.floor(v / 100) * 60 + (v % 100)).cast("int")


typed = (typed
         .withColumn("crs_dep_min", hhmm_to_min("CRSDepTime"))
         .withColumn("crs_arr_min", hhmm_to_min("CRSArrTime"))
         .withColumn("dep_min", hhmm_to_min("DepTime"))
         .withColumn("arr_min", hhmm_to_min("ArrTime"))
         .withColumn("dep_hour", F.coalesce(F.floor(F.col("crs_dep_min") / 60), F.lit(-1)).cast("int"))
         .withColumn("arr_hour", F.coalesce(F.floor(F.col("crs_arr_min") / 60), F.lit(-1)).cast("int")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Split cancelled and diverted flights
# MAGIC Their delay columns are null by design, so imputing them would invent data. They go to their own
# MAGIC table. They are still used in Gold for the congestion counts, because a cancelled flight still
# MAGIC occupied a slot in the published schedule.

# COMMAND ----------

is_bad = (F.col("Cancelled") == 1) | (F.col("Diverted") == 1)
cancelled = typed.filter(is_bad).select(
    "FlightDate", "Month", "Reporting_Airline", "Tail_Number", "Origin", "Dest", "dep_hour",
    "arr_hour", "crs_dep_min", "Cancelled", "CancellationCode", "Diverted")
flights = typed.filter(~is_bad)

# De-duplicate on the same key as Phase 2 (Phase 2 found 0 duplicates; we re-check at scale).
n_before_dedup = flights.count()
flights = flights.dropDuplicates(DEDUP_KEY)
n_after_dedup = flights.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delay causes, missing delays, engineered columns
# MAGIC - Cause minutes are only reported for flights 15+ minutes late, so a null usually means "does
# MAGIC   not apply". We fill with 0 and keep `cause_unreported` for late flights whose causes are all blank.
# MAGIC - Rows with no departure or arrival delay at all cannot be analysed and are dropped (Phase 2: 0 rows).
# MAGIC - `early_arrival` and `minutes_early` are new in Phase 3, for the professor's early-arrival question.

# COMMAND ----------

all_null = F.lit(True)
for c in CAUSES:
    all_null = all_null & F.col(c).isNull()
flights = (flights
           .withColumn("cause_unreported", ((F.col("ArrDel15") == 1) & all_null).cast("int"))
           .fillna({c: 0.0 for c in CAUSES}))

n_before_nodelay = flights.count()
flights = flights.dropna(subset=["ArrDelay", "DepDelay", "ArrDel15", "DepDel15"])
n_after_nodelay = flights.count()

season = (F.when(F.col("Month").isin(12, 1, 2), "winter")
          .when(F.col("Month").isin(3, 4, 5), "spring")
          .when(F.col("Month").isin(6, 7, 8), "summer")
          .otherwise("fall"))
dist_bin = (F.when(F.col("Distance") < 500, "<500").when(F.col("Distance") < 1000, "500-1000")
            .when(F.col("Distance") < 1500, "1000-1500").when(F.col("Distance") < 2500, "1500-2500")
            .otherwise("2500+"))


def signed_log(c):
    return F.signum(F.col(c)) * F.log1p(F.abs(F.col(c)))


flights = (flights
           .withColumn("is_weekend", F.col("DayOfWeek").isin(6, 7).cast("int"))
           .withColumn("season", season)
           .withColumn("route", F.concat_ws("-", "Origin", "Dest"))
           .withColumn("distance_bin", dist_bin)
           .withColumn("arr_delay_log", signed_log("ArrDelay"))
           .withColumn("dep_delay_log", signed_log("DepDelay"))
           .withColumn("early_arrival", (F.col("ArrDelay") < 0).cast("int"))
           .withColumn("minutes_early", F.greatest(-F.col("ArrDelay"), F.lit(0.0))))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tukey fences per month (flag, never delete)
# MAGIC Extreme delays are exactly the cascades this project studies, so outliers are flagged and kept.
# MAGIC `percentile_approx` is the scalable Spark version of the pandas quantiles used in Phase 2.

# COMMAND ----------

fences = (flights.groupBy("Month")
          .agg(F.percentile_approx("ArrDelay", 0.25, 10000).alias("q1"),
               F.percentile_approx("ArrDelay", 0.75, 10000).alias("q3"))
          .withColumn("iqr_low", F.col("q1") - 1.5 * (F.col("q3") - F.col("q1")))
          .withColumn("iqr_high", F.col("q3") + 1.5 * (F.col("q3") - F.col("q1"))))
flights = (flights.join(F.broadcast(fences.select("Month", "iqr_low", "iqr_high")), "Month")
           .withColumn("arr_outlier_iqr",
                       ((F.col("ArrDelay") > F.col("iqr_high")) | (F.col("ArrDelay") < F.col("iqr_low"))).cast("int"))
           .drop("iqr_low", "iqr_high"))

# COMMAND ----------

save(flights, "silver_flights", partition_by="Month")
save(cancelled, "silver_cancelled_diverted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleaning stats and validation

# COMMAND ----------

s = spark.table(T("silver_flights"))
stats = (spark.table(T("bronze_ontime")).groupBy(F.col("_source_month").alias("Month")).agg(F.count("*").alias("rows_in"))
         .join(s.groupBy("Month").agg(F.count("*").alias("rows_clean"),
                                      F.sum("arr_outlier_iqr").alias("outliers_flagged"),
                                      F.sum("cause_unreported").alias("cause_unreported")), "Month")
         .join(spark.table(T("silver_cancelled_diverted")).groupBy("Month")
               .agg(F.count("*").alias("cancelled_or_diverted")), "Month", "left")
         .join(fences.select("Month", "iqr_low", "iqr_high"), "Month")
         .orderBy("Month"))
save(stats, "silver_cleaning_stats")
show(stats)
print(f"duplicates removed: {n_before_dedup - n_after_dedup:,}")
print(f"rows dropped for missing delay: {n_before_nodelay - n_after_nodelay:,}")
tot = stats.agg(F.sum("rows_in"), F.sum("rows_clean"), F.sum("cancelled_or_diverted")).first()
print(f"raw {tot[0]:,} -> kept {tot[1]:,}, cancelled/diverted {tot[2]:,}   (Phase 2: 7,079,061 -> 6,965,247, 113,814)")

# COMMAND ----------

checks = s.groupBy("Month").agg(
    F.sum((~F.col("dep_hour").between(0, 23)).cast("int")).alias("hour_out_of_range"),
    F.sum((F.col("Distance") <= 0).cast("int")).alias("nonpositive_distance"),
    F.sum((F.month("FlightDate") != F.col("Month")).cast("int")).alias("month_mismatch"),
    F.sum(((F.col("ArrDelay") >= 15).cast("int") != F.col("ArrDel15").cast("int")).cast("int")).alias("arrdel15_inconsistent"),
    F.sum(((F.col("DepDelay") >= 15).cast("int") != F.col("DepDel15").cast("int")).cast("int")).alias("depdel15_inconsistent"),
    F.sum((F.abs("ArrDelay") > 2880).cast("int")).alias("delay_beyond_48h"),
).orderBy("Month")
save(checks, "silver_validation")
show(checks)
