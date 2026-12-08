# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold build: curated tables for the use cases and the models
# MAGIC
# MAGIC **Inputs:** `silver_flights`, `silver_cancelled_diverted` (from 02).
# MAGIC
# MAGIC | Gold table | Grain | Used by |
# MAGIC |---|---|---|
# MAGIC | `gold_flights` | one completed flight, with congestion and tail-number rotation features | 04, 05 |
# MAGIC | `gold_rotation_pairs` | one aircraft turn (inbound leg -> next departure of the same plane) | UC1, 05 |
# MAGIC | `gold_carryover_by_carrier` | carrier (plus `ALL`) | UC1 |
# MAGIC | `gold_chain_growth` | first-leg delay bucket x leg of day | UC1 |
# MAGIC | `gold_connection_cities` | airport where the plane turns | UC1 |
# MAGIC | `gold_tail_routes` / `gold_tail_route_buckets` | aircraft / route-loyalty bucket | UC1 |
# MAGIC | `gold_carrier_scorecard`, `gold_carrier_monthly` | carrier, carrier x month | UC1 |
# MAGIC | `gold_airport_carrier_top15` | top-15 delay airport x carrier | UC1 |
# MAGIC | `gold_airport_daily` | airport x day | 04, 06 |

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

s = spark.table(T("silver_flights"))
c = spark.table(T("silver_cancelled_diverted"))

CARRIER_NAMES = {
    "AA": "American", "DL": "Delta", "UA": "United", "WN": "Southwest", "AS": "Alaska",
    "B6": "JetBlue", "NK": "Spirit", "F9": "Frontier", "G4": "Allegiant", "HA": "Hawaiian",
    "9E": "Endeavor (DL regional)", "MQ": "Envoy (AA regional)", "OH": "PSA (AA regional)",
    "OO": "SkyWest (regional)", "YX": "Republic (regional)",
}
CARRIER_GROUP = {
    "AA": "Big 4", "DL": "Big 4", "UA": "Big 4", "WN": "Big 4",
    "AS": "Mid-size", "B6": "Mid-size", "HA": "Mid-size",
    "NK": "Ultra low cost", "F9": "Ultra low cost", "G4": "Ultra low cost",
    "9E": "Regional", "MQ": "Regional", "OH": "Regional", "OO": "Regional", "YX": "Regional",
}
carriers = spark.createDataFrame(
    [(k, CARRIER_NAMES[k], CARRIER_GROUP[k]) for k in CARRIER_NAMES],
    "Reporting_Airline string, carrier_name string, carrier_group string")
save(carriers, "gold_dim_carrier")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Congestion features (known from the schedule, before departure)
# MAGIC Counted over every scheduled flight, cancelled and diverted ones included.

# COMMAND ----------

sched = (s.select("FlightDate", "Origin", "Dest", "dep_hour", "arr_hour")
         .unionByName(c.select("FlightDate", "Origin", "Dest", "dep_hour", "arr_hour")))
o_hr = sched.groupBy("Origin", "FlightDate", "dep_hour").agg(F.count("*").alias("origin_hour_flights"))
d_hr = sched.groupBy("Dest", "FlightDate", "arr_hour").agg(F.count("*").alias("dest_hour_flights"))
o_day = sched.groupBy("Origin", "FlightDate").agg(F.count("*").alias("origin_day_flights"))

g = (s.join(o_hr, ["Origin", "FlightDate", "dep_hour"], "left")
      .join(d_hr, ["Dest", "FlightDate", "arr_hour"], "left")
      .join(o_day, ["Origin", "FlightDate"], "left")
      .fillna({"origin_hour_flights": 0, "dest_hour_flights": 0, "origin_day_flights": 0}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Tail-number rotation features (the cascade)
# MAGIC For each aircraft and day, legs are ordered by scheduled departure. A previous leg only counts if
# MAGIC it landed at the airport this leg departs from (a true rotation), same rule as Phase 2.
# MAGIC
# MAGIC New in Phase 3:
# MAGIC - `sched_turn_min`: scheduled minutes between the inbound's scheduled arrival and this departure
# MAGIC   (the buffer the airline planned)
# MAGIC - `prev_origin`: the upstream city the delay came from
# MAGIC - `first_leg_dep_delay`: how late the plane's first flight of the day left (for "does it grow?")
# MAGIC - `prev_early`: whether the inbound landed early (for the early-arrival question)

# COMMAND ----------

w = Window.partitionBy("Tail_Number", "FlightDate").orderBy("crs_dep_min", "Flight_Number_Reporting_Airline")
w_all = w.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
has_tail = F.col("Tail_Number").isNotNull()

g = (g.withColumn("leg_of_day", F.when(has_tail, F.row_number().over(w)))
      .withColumn("legs_that_day", F.when(has_tail, F.count("*").over(w_all)))
      .withColumn("_prev_dest", F.lag("Dest").over(w))
      .withColumn("_ok", has_tail & (F.col("_prev_dest") == F.col("Origin")))
      .withColumn("prev_arr_delay", F.when(F.col("_ok"), F.lag("ArrDelay").over(w)))
      .withColumn("prev_dep_delay", F.when(F.col("_ok"), F.lag("DepDelay").over(w)))
      .withColumn("prev_origin", F.when(F.col("_ok"), F.lag("Origin").over(w)))
      .withColumn("prev_early", F.when(F.col("_ok"), F.lag("early_arrival").over(w)))
      .withColumn("_turn", F.col("crs_dep_min") - F.lag("crs_arr_min").over(w))
      .withColumn("sched_turn_min", F.when(F.col("_ok") & (F.col("_turn") >= 0), F.col("_turn")))
      .withColumn("first_leg_dep_delay", F.when(has_tail, F.first("DepDelay").over(w_all)))
      .drop("_prev_dest", "_ok", "_turn"))

save(g, "gold_flights", partition_by="Month")
gf = spark.table(T("gold_flights"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Rotation pairs (one row per aircraft turn)

# COMMAND ----------

pairs = (gf.filter(F.col("prev_arr_delay").isNotNull())
         .select("FlightDate", "Month", "Reporting_Airline", "Tail_Number", "prev_origin",
                 F.col("Origin").alias("turn_airport"), "Dest", "leg_of_day", "dep_hour",
                 "prev_arr_delay", "prev_dep_delay", "prev_early", "sched_turn_min",
                 "DepDelay", "DepDel15", "ArrDelay", "ArrDel15", "first_leg_dep_delay")
         .withColumn("inbound_late15", (F.col("prev_arr_delay") >= 15).cast("int"))
         .withColumn("absorbed", ((F.col("prev_arr_delay") >= 15) & (F.col("DepDelay") < 15)).cast("int"))
         .withColumn("passed_on_min", F.col("DepDelay") - F.col("prev_arr_delay")))
save(pairs, "gold_rotation_pairs", partition_by="Month")
pairs = spark.table(T("gold_rotation_pairs"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The 0.93 carry-over, by carrier (professor: "do the .93 by carrier, big ones vs small ones")
# MAGIC Same method as Phase 2: bin the inbound delay into 15-minute bins from -30 to 240, take the
# MAGIC median departure delay per bin, then fit a line through the bin medians. Phase 2 used Theil-Sen;
# MAGIC here `regr_slope` (least squares) runs on the bin medians, which are already resistant to
# MAGIC outliers. As a second estimate we also fit least squares on all raw pairs with an inbound delay of
# MAGIC 15 to 240 minutes, to see whether the two methods agree.

# COMMAND ----------

binned = (pairs.withColumn("prev_bin", F.floor(F.least(F.greatest("prev_arr_delay", F.lit(-30)), F.lit(240)) / 15) * 15))
by_bin = (binned.groupBy("Reporting_Airline", "prev_bin")
          .agg(F.count("*").alias("n"), F.percentile_approx("DepDelay", 0.5, 1000).alias("median_dep"))
          .unionByName(binned.groupBy("prev_bin")
                       .agg(F.count("*").alias("n"), F.percentile_approx("DepDelay", 0.5, 1000).alias("median_dep"))
                       .withColumn("Reporting_Airline", F.lit("ALL"))))
save(by_bin, "gold_carryover_bins")

slope_bins = (by_bin.filter("n >= 100 AND prev_bin >= 0")
              .groupBy("Reporting_Airline")
              .agg(F.regr_slope("median_dep", "prev_bin").alias("carryover_slope_binned"),
                   F.regr_intercept("median_dep", "prev_bin").alias("intercept_binned"),
                   F.count("*").alias("bins_used")))
late = pairs.filter("prev_arr_delay BETWEEN 15 AND 240")
slope_raw = (late.groupBy("Reporting_Airline")
             .agg(F.regr_slope("DepDelay", "prev_arr_delay").alias("carryover_slope_raw"),
                  F.count("*").alias("late_inbound_turns"),
                  F.avg("absorbed").alias("absorb_rate"),
                  F.percentile_approx("sched_turn_min", 0.5).alias("median_sched_turn_min"))
             .unionByName(late.agg(F.regr_slope("DepDelay", "prev_arr_delay").alias("carryover_slope_raw"),
                                   F.count("*").alias("late_inbound_turns"),
                                   F.avg("absorbed").alias("absorb_rate"),
                                   F.percentile_approx("sched_turn_min", 0.5).alias("median_sched_turn_min"))
                          .withColumn("Reporting_Airline", F.lit("ALL"))))
volume = gf.groupBy("Reporting_Airline").agg(F.count("*").alias("flights"))
carry = (slope_bins.join(slope_raw, "Reporting_Airline", "outer")
         .join(volume, "Reporting_Airline", "left")
         .join(spark.table(T("gold_dim_carrier")), "Reporting_Airline", "left")
         .orderBy(F.desc("flights")))
save(carry, "gold_carryover_by_carrier")
show(carry)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Does a 30-minute delay grow through the day? (professor: "30 min late, carry over, does it grow?")
# MAGIC Group each aircraft-day by how late its **first** flight left, then follow the median departure
# MAGIC and arrival delay leg by leg. If the median keeps rising, the delay is growing; if it falls,
# MAGIC turn buffers are absorbing it.

# COMMAND ----------

bucket = (F.when(F.col("first_leg_dep_delay") < 15, "a: under 15")
          .when(F.col("first_leg_dep_delay") < 30, "b: 15-29")
          .when(F.col("first_leg_dep_delay") < 60, "c: 30-59")
          .when(F.col("first_leg_dep_delay") < 120, "d: 60-119")
          .otherwise("e: 120+"))
chain = (gf.filter(F.col("leg_of_day").isNotNull() & (F.col("leg_of_day") <= 7))
         .withColumn("first_leg_bucket", bucket)
         .groupBy("first_leg_bucket", "leg_of_day")
         .agg(F.count("*").alias("flights"),
              F.percentile_approx("DepDelay", 0.5, 1000).alias("median_dep_delay"),
              F.percentile_approx("ArrDelay", 0.5, 1000).alias("median_arr_delay"),
              F.avg("DepDel15").alias("dep_delay15_rate"))
         .orderBy("first_leg_bucket", "leg_of_day"))
save(chain, "gold_chain_growth")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Connection cities (professor: "wonder about the connection cities")
# MAGIC Every turn happens at an airport. For each airport we measure how much inbound lateness it
# MAGIC receives and how much it passes on to the next departure. `median_passed_on_min` below 0 means
# MAGIC the airport claws minutes back during the turn; above 0 means it adds to the delay.

# COMMAND ----------

conn = (pairs.groupBy("turn_airport")
        .agg(F.count("*").alias("turns"),
             F.avg("inbound_late15").alias("late_inbound_share"),
             F.sum("inbound_late15").alias("late_inbound_turns"),
             F.avg(F.when(F.col("inbound_late15") == 1, F.col("absorbed"))).alias("absorb_rate"),
             F.percentile_approx(F.when(F.col("inbound_late15") == 1, F.col("passed_on_min")), 0.5)
              .alias("median_passed_on_min"),
             F.percentile_approx("sched_turn_min", 0.5).alias("median_sched_turn_min"),
             F.countDistinct("prev_origin").alias("upstream_cities"))
        .filter("turns >= 5000")
        .orderBy(F.desc("turns")))
save(conn, "gold_connection_cities")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Do tail numbers fly the same route? (professor: "do the tail numbers follow the same route?")
# MAGIC Per aircraft: distinct routes flown, share of flights on its single most common route, and how
# MAGIC often a day's full sequence of legs repeats the previous day it flew. Then we check whether
# MAGIC "route-loyal" planes absorb delays differently from planes that roam the network.

# COMMAND ----------

tail_route = gf.filter(F.col("Tail_Number").isNotNull()).groupBy("Tail_Number", "route").agg(F.count("*").alias("n"))
top_route = (tail_route.withColumn("rk", F.row_number().over(Window.partitionBy("Tail_Number").orderBy(F.desc("n"), "route")))
             .filter("rk = 1").select("Tail_Number", F.col("route").alias("top_route"), F.col("n").alias("top_route_flights")))
day_seq = (gf.filter(F.col("Tail_Number").isNotNull())
           .groupBy("Tail_Number", "FlightDate")
           .agg(F.array_join(F.transform(F.array_sort(F.collect_list(F.struct("crs_dep_min", "route"))),
                                         lambda x: x["route"]), ">").alias("day_sequence")))
wd = Window.partitionBy("Tail_Number").orderBy("FlightDate")
day_seq = day_seq.withColumn("same_as_prev_day", (F.col("day_sequence") == F.lag("day_sequence").over(wd)).cast("int"))
tails = (gf.filter(F.col("Tail_Number").isNotNull())
         .groupBy("Tail_Number")
         .agg(F.first("Reporting_Airline").alias("Reporting_Airline"),
              F.count("*").alias("flights"),
              F.countDistinct("route").alias("distinct_routes"),
              F.countDistinct("Origin").alias("distinct_airports"),
              F.countDistinct("FlightDate").alias("days_flown"))
         .join(top_route, "Tail_Number")
         .join(day_seq.groupBy("Tail_Number").agg(F.avg("same_as_prev_day").alias("repeat_day_share")), "Tail_Number")
         .join(pairs.filter("inbound_late15 = 1").groupBy("Tail_Number")
               .agg(F.count("*").alias("late_inbound_turns"), F.avg("absorbed").alias("absorb_rate"),
                    F.avg("passed_on_min").alias("avg_passed_on_min")), "Tail_Number", "left")
         .withColumn("top_route_share", F.col("top_route_flights") / F.col("flights"))
         .filter("flights >= 50"))
save(tails, "gold_tail_routes")

loyalty = (F.when(F.col("top_route_share") >= 0.5, "1: very loyal (50%+ on one route)")
           .when(F.col("top_route_share") >= 0.2, "2: loyal (20-50%)")
           .when(F.col("top_route_share") >= 0.05, "3: mixed (5-20%)")
           .otherwise("4: roams (<5%)"))
buckets = (spark.table(T("gold_tail_routes")).withColumn("route_loyalty", loyalty)
           .groupBy("route_loyalty")
           .agg(F.count("*").alias("aircraft"), F.sum("flights").alias("flights"),
                F.percentile_approx("distinct_routes", 0.5).alias("median_distinct_routes"),
                F.avg("repeat_day_share").alias("avg_repeat_day_share"),
                (F.sum(F.col("absorb_rate") * F.col("late_inbound_turns")) / F.sum("late_inbound_turns")).alias("absorb_rate"),
                (F.sum(F.col("avg_passed_on_min") * F.col("late_inbound_turns")) / F.sum("late_inbound_turns")).alias("avg_passed_on_min"))
           .orderBy("route_loyalty"))
save(buckets, "gold_tail_route_buckets")
show(buckets)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Carrier scorecard and monthly trend (UC1, carriers)
# MAGIC "Need a way to measure carrier to volume": every rate is per flight (or per 1,000 flights), and
# MAGIC `share_of_us_flights` puts each carrier's size next to its performance so big and small carriers
# MAGIC can be compared fairly.

# COMMAND ----------

canc = c.groupBy("Reporting_Airline").agg(F.sum("Cancelled").alias("cancelled"), F.sum("Diverted").alias("diverted"))
CAUSES = ["CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay"]
score = (gf.groupBy("Reporting_Airline")
         .agg(F.count("*").alias("flights"),
              F.avg("DepDel15").alias("dep_delay15_rate"),
              F.avg("ArrDel15").alias("arr_delay15_rate"),
              F.avg("early_arrival").alias("early_arrival_share"),
              F.percentile_approx(F.when(F.col("early_arrival") == 1, F.col("minutes_early")), 0.5).alias("median_minutes_early"),
              F.percentile_approx(F.when(F.col("DepDel15") == 1, F.col("DepDelay") - F.col("ArrDelay")), 0.5)
               .alias("median_minutes_recovered_in_air"),
              F.avg(F.col("CRSElapsedTime") - F.col("ActualElapsedTime")).alias("avg_block_padding_min"),
              *[F.sum(x).alias(x) for x in CAUSES])
         .join(canc, "Reporting_Airline", "left")
         .join(spark.table(T("gold_carryover_by_carrier"))
               .select("Reporting_Airline", "carryover_slope_binned", "carryover_slope_raw", "absorb_rate"),
               "Reporting_Airline", "left")
         .join(spark.table(T("gold_dim_carrier")), "Reporting_Airline", "left"))
total_minutes = sum(F.col(x) for x in CAUSES)
tot_flights = gf.count()
score = (score
         .withColumn("cancel_rate", F.col("cancelled") / (F.col("flights") + F.col("cancelled") + F.col("diverted")))
         .withColumn("share_of_us_flights", F.col("flights") / F.lit(tot_flights))
         .withColumn("late_aircraft_share", F.col("LateAircraftDelay") / total_minutes)
         .withColumn("carrier_cause_share", F.col("CarrierDelay") / total_minutes)
         .withColumn("weather_cause_share", F.col("WeatherDelay") / total_minutes)
         .withColumn("delay_minutes_per_1000_flights", total_minutes / F.col("flights") * 1000)
         .drop(*CAUSES))
# Resilience index: average rank on four "handles delays well" measures (1 = best).
for col_, asc in [("arr_delay15_rate", True), ("cancel_rate", True), ("absorb_rate", False), ("carryover_slope_raw", True)]:
    order = F.col(col_).asc() if asc else F.col(col_).desc()
    score = score.withColumn(f"rank_{col_}", F.rank().over(Window.orderBy(order)))
score = score.withColumn("resilience_rank_avg",
                         (F.col("rank_arr_delay15_rate") + F.col("rank_cancel_rate") +
                          F.col("rank_absorb_rate") + F.col("rank_carryover_slope_raw")) / 4)
save(score.orderBy("resilience_rank_avg"), "gold_carrier_scorecard")
show(spark.table(T("gold_carrier_scorecard")))

monthly = (gf.groupBy("Reporting_Airline", "Month")
           .agg(F.count("*").alias("flights"), F.avg("ArrDel15").alias("arr_delay15_rate"),
                F.avg("early_arrival").alias("early_arrival_share"),
                F.avg(F.col("LateAircraftDelay")).alias("late_aircraft_min_per_flight"))
           .join(c.groupBy("Reporting_Airline", "Month").agg(F.sum("Cancelled").alias("cancelled")),
                 ["Reporting_Airline", "Month"], "left")
           .fillna({"cancelled": 0})
           .withColumn("cancel_rate", F.col("cancelled") / (F.col("flights") + F.col("cancelled"))))
save(monthly, "gold_carrier_monthly")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Top 15 delay airports broken out by carrier (professor: "expand top 15 airports by carrier")

# COMMAND ----------

ap = (gf.groupBy("Origin").agg(F.count("*").alias("flights"), F.avg("DepDel15").alias("airport_dep_delay15_rate"))
      .filter("flights >= 5000"))
top15 = ap.orderBy(F.desc("airport_dep_delay15_rate")).limit(15)
apc = (gf.join(top15.select("Origin", "airport_dep_delay15_rate"), "Origin")
       .groupBy("Origin", "airport_dep_delay15_rate", "Reporting_Airline")
       .agg(F.count("*").alias("flights"), F.avg("DepDel15").alias("dep_delay15_rate"))
       .filter("flights >= 300"))
save(apc, "gold_airport_carrier_top15")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Airport-day table (joined with weather in 04, and summarized by ai_query in 06)

# COMMAND ----------

ad = (gf.groupBy("Origin", "FlightDate", "Month")
      .agg(F.count("*").alias("flights"),
           F.avg("DepDel15").alias("dep_delay15_rate"),
           F.avg("DepDelay").alias("avg_dep_delay"),
           *[F.sum(x).alias(x) for x in CAUSES])
      .join(c.groupBy("Origin", "FlightDate").agg(F.sum("Cancelled").alias("cancelled")),
            ["Origin", "FlightDate"], "left")
      .fillna({"cancelled": 0}))
save(ad, "gold_airport_daily")
