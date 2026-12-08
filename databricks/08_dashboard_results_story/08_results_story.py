# Databricks notebook source
# MAGIC %md
# MAGIC # 08 Results story: flight-delay cascades across the U.S. air network (2024)
# MAGIC **Team:** Lahari Talasila, Karthika Sundararajan. EAS 587, Fall 2026.
# MAGIC
# MAGIC This notebook is the one-stop summary. It reads only finished tables, so it runs in about a minute.
# MAGIC The interactive version of the same results is the AI/BI dashboard built from
# MAGIC `dashboard_queries.sql` (see the README in this folder).
# MAGIC
# MAGIC **What we asked:** (1) How does one late plane spread delay through the day and the network, and which
# MAGIC carriers stop it best once size is accounted for (does Spirit's 2024 bankruptcy show in the data)?
# MAGIC (2) How early and how well can we predict a 15+ minute departure delay, and why did the worst days happen?
# MAGIC
# MAGIC **How:** 7.08 M BTS flight records -> Bronze/Silver/Gold Delta tables in Spark; NOAA daily
# MAGIC weather for 37 airports as the secondary source; Spark ML (logistic regression, random forest,
# MAGIC GBT; linear and GBT regression); `ai_query()` to label and explain the worst disruption days.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import base64
from pyspark.sql import functions as F

FIG_DIR = f"{RAW_ROOT}/figures"
os.makedirs(FIG_DIR, exist_ok=True)


def show_png(name):
    path = f"{FIG_DIR}/{name}.png"
    if IS_DATABRICKS and os.path.exists(path):
        displayHTML(f'<img src="data:image/png;base64,{base64.b64encode(open(path, "rb").read()).decode()}" style="max-width:900px">')
    else:
        print("figure:", path, "exists" if os.path.exists(path) else "MISSING (run 07 first)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The pipeline in numbers

# COMMAND ----------

nums = {
    "bronze rows (raw BTS)": spark.table(T("bronze_ontime")).count(),
    "silver flights (completed)": spark.table(T("silver_flights")).count(),
    "cancelled or diverted (set aside)": spark.table(T("silver_cancelled_diverted")).count(),
    "aircraft turns analysed": spark.table(T("gold_rotation_pairs")).count(),
    "airport-days of weather": spark.table(T("silver_weather_daily")).count(),
    "flights with origin weather": spark.table(T("gold_flights_weather")).filter("has_origin_weather = 1").count(),
    "disruption days labelled by ai_query": spark.table(T("gold_ai_disruption_labels")).count(),
}
show(spark.createDataFrame([(k, int(v)) for k, v in nums.items()], "item string, count long"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key findings (generated from the tables by notebook 07)

# COMMAND ----------

show(spark.table(T("gold_key_findings")).orderBy("n"), 50)

# COMMAND ----------

# MAGIC %md
# MAGIC ## UC1 Delay cascades and who stops them (part A: how delays travel)

# COMMAND ----------

for f_ in ["uc1_carryover_by_carrier", "uc1_chain_growth", "uc1_turn_buffer", "uc1_connection_cities"]:
    show_png(f_)

# COMMAND ----------

# MAGIC %md
# MAGIC ## UC2 Predicting delays (with weather and ai_query)

# COMMAND ----------

for f_ in ["uc2_model_comparison", "uc2_feature_importance", "uc2_weather_effect", "uc2_corridor_july", "uc2_ai_drivers"]:
    show_png(f_)
show(spark.table(T("gold_model_results")).orderBy(F.desc("pr_auc")))
show(spark.table(T("gold_ai_disruption_labels")).orderBy(F.desc("excess_delayed"))
     .select("Origin", "FlightDate", "dep_delay15_rate", "primary_driver", "confidence", "known_event", "explanation"), 15)

# COMMAND ----------

# MAGIC %md
# MAGIC ## UC1 part B: carriers, resilience and the Spirit case study

# COMMAND ----------

for f_ in ["uc1_carrier_size_vs_delay", "uc1_top15_airports_by_carrier", "uc1_spirit_case_study"]:
    show_png(f_)
show(spark.table(T("gold_carrier_scorecard")).select("Reporting_Airline", "carrier_name", "carrier_group", "flights",
     "arr_delay15_rate", "cancel_rate", "absorb_rate", "carryover_slope_raw", "early_arrival_share", "resilience_rank_avg")
     .orderBy("resilience_rank_avg"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Professor's heat-map request: the Phase 2 weekday x hour heat map, filtered
# MAGIC Two filtered versions side by side: (left) January only, the worst month of the winter spike;
# MAGIC (right) all of 2024 but counting only the **worst 10% of delays** (departures at or above the
# MAGIC 90th percentile of departure delay), so the map shows where the severe delays concentrate rather
# MAGIC than the everyday 15-minute ones. Change the `heatmap_month` widget to filter another month.

# COMMAND ----------

try:
    dbutils.widgets.text("heatmap_month", "1")
    HM_MONTH = int(dbutils.widgets.get("heatmap_month"))
except Exception:
    HM_MONTH = 1
gf = spark.table(T("gold_flights")).filter("dep_hour BETWEEN 5 AND 23")
p90 = gf.select(F.percentile_approx("DepDelay", 0.9)).first()[0]
h1 = (gf.filter(F.col("Month") == HM_MONTH).groupBy("DayOfWeek", "dep_hour").agg(F.avg("DepDel15").alias("v"),
      F.count("*").alias("n")).toPandas())
h2 = (gf.groupBy("DayOfWeek", "dep_hour").agg(F.avg((F.col("DepDelay") >= p90).cast("int")).alias("v"),
      F.count("*").alias("n")).toPandas())
fig, ax = plt.subplots(1, 2, figsize=(14, 4.2))
for a, h, title in [(ax[0], h1, f"Month {HM_MONTH}: % departures 15+ min late"),
                    (ax[1], h2, f"2024: % departures in the worst 10% (>= {p90:.0f} min late)")]:
    pv = h[h.n >= 100].pivot(index="DayOfWeek", columns="dep_hour", values="v") * 100
    im = a.imshow(pv.values, aspect="auto", cmap="viridis")
    a.set_xticks(range(len(pv.columns)), pv.columns, fontsize=8)
    a.set_yticks(range(len(pv.index)), [["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][int(d) - 1] for d in pv.index])
    a.set(title=title, xlabel="Scheduled departure hour")
    fig.colorbar(im, ax=a, label="%")
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/story_heatmaps_filtered.png", dpi=150)
plt.close(fig)
show_png("story_heatmaps_filtered")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Limitations we want the reader to know
# MAGIC - **Weather is observed, not forecast.** Model B uses the day's actual weather as a stand-in for a
# MAGIC   good forecast, so its scores are an upper bound on what a real day-ahead system would get.
# MAGIC - **Weather covers 37 airports.** Flights from smaller airports are left out of the models.
# MAGIC - **BTS cause codes are self-reported by airlines**, and the line between "carrier" and "late aircraft"
# MAGIC   may not be drawn the same way by every airline.
# MAGIC - **One year, one bankruptcy.** The Spirit result is a case study, not a validated predictor.
# MAGIC - **LLM labels are checked, not trusted.** `known_event` claims come from the model's own knowledge
# MAGIC   and must be verified before they are quoted.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bundle every figure into one zip for the slides
# MAGIC Download `figures_for_slides.zip` from the `raw` volume in Catalog Explorer (one file instead of 14).

# COMMAND ----------

import shutil
# Volumes do not allow the seek-and-rewrite that zip files need, so build the zip on local disk
# first and then copy the finished file into the volume.
local_zip = shutil.make_archive("/tmp/figures_for_slides", "zip", FIG_DIR)
zip_path = shutil.copy(local_zip, f"{RAW_ROOT}/figures_for_slides.zip")
print("saved", zip_path, "with", len([f for f in os.listdir(FIG_DIR) if f.endswith(".png")]), "figures")
