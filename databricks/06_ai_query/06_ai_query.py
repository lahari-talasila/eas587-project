# Databricks notebook source
# MAGIC %md
# MAGIC # 06 ai_query(): using an LLM to explain *why* the worst delay days happened
# MAGIC
# MAGIC The numbers tell us **when** and **where** delays spiked (January, July, late December), but not
# MAGIC **why**. Answering "why" for hundreds of airport-days by hand would mean reading weather logs,
# MAGIC cause codes and carrier breakdowns one day at a time. This notebook gives that job to an LLM through
# MAGIC Databricks `ai_query()`, in SQL, over a Gold table, and then **checks the LLM's answers against
# MAGIC the data** instead of trusting them.
# MAGIC
# MAGIC | Step | Experiment | Expected outcome |
# MAGIC |---|---|---|
# MAGIC | 1 | Smoke test: one call | confirm the endpoint works |
# MAGIC | 2 | Naive use: ask the LLM to *predict* delays for 200 flights | compare with our GBT (we expect the LLM to lose) |
# MAGIC | 3 | Prompt v1: free-text explanation of a disruption day | readable, but impossible to aggregate |
# MAGIC | 4 | Prompt v2 (final): structured JSON label + evidence for the 80 worst airport-days | becomes a new Gold table |
# MAGIC | 5 | Validate v2 against weather and cause data | how often is the LLM right? |
# MAGIC | 6 | Blind carrier review (UC1, carriers): anonymized scorecards, LLM flags operational stress | does it pick out Spirit without knowing the names? |
# MAGIC
# MAGIC **Inputs:** `gold_airport_daily_weather`, `gold_flights`, `silver_cancelled_diverted`,
# MAGIC `gold_model_predictions`, `gold_carrier_scorecard`, `gold_carrier_monthly`.
# MAGIC **Outputs:** `ai_naive_predictions`, `ai_v1_free_text`, `gold_ai_disruption_labels`,
# MAGIC `gold_ai_label_validation`, `gold_ai_driver_by_month`, `gold_ai_carrier_review`.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

import json
from pyspark.sql import functions as F
from pyspark.sql import Window

try:
    dbutils.widgets.text("llm_endpoint", "databricks-meta-llama-3-3-70b-instruct")
    ENDPOINT = dbutils.widgets.get("llm_endpoint")
except Exception:
    ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"
try:
    dbutils.widgets.text("min_flights_per_day", "150")
    MIN_FLIGHTS = int(dbutils.widgets.get("min_flights_per_day"))
except Exception:
    MIN_FLIGHTS = 150
print("LLM endpoint:", ENDPOINT, "(change the widget if your workspace lists a different model under Serving)")


def txt(*parts):
    """concat() that never turns the whole prompt into NULL when one value is missing."""
    return F.concat(*[F.coalesce(p.cast("string"), F.lit("n/a")) for p in parts])


def ai(df, prompt_col: str, out_col: str, schema: dict = None, view: str = "ai_in"):
    """Run ai_query() over every row of df. Returns df + out_col (text or JSON string) + out_col_error.
    failOnError => false keeps one bad row from failing the whole batch."""
    if not IS_DATABRICKS:  # local test harness has no model endpoint: return a placeholder answer
        return _mock(df, prompt_col, out_col, schema)
    df.createOrReplaceTempView(view)
    fmt = ""
    if schema:
        rf = json.dumps({"type": "json_schema", "json_schema": {"name": "answer", "schema": schema, "strict": True}})
        fmt = ", responseFormat => '" + rf.replace("'", "''") + "'"
    q = (f"SELECT *, ai_query('{ENDPOINT}', {prompt_col}{fmt}, failOnError => false) AS _r FROM {view}")
    out = spark.sql(q)
    # The struct's answer field has been called "result" in some runtime versions and "response" in others.
    fields = [f.name for f in out.schema["_r"].dataType.fields]
    ans = "response" if "response" in fields else "result"
    return (out.withColumn(out_col, F.col(f"_r.{ans}"))
            .withColumn(f"{out_col}_error", F.col("_r.errorMessage")).drop("_r"))


def _mock(df, prompt_col, out_col, schema):
    if schema is None:
        val = F.lit("(local test: no LLM) free-text answer")
    elif "primary_driver" in schema["properties"]:
        val = F.to_json(F.struct(
            F.when(F.col(prompt_col).contains("thunder: yes"), "local_thunderstorms").otherwise("unclear").alias("primary_driver"),
            F.lit("medium").alias("confidence"), F.lit("none").alias("known_event"),
            F.lit("mock").alias("explanation"), F.array(F.lit("weather")).alias("evidence_used")))
    elif "stress_level" in schema["properties"]:
        val = F.to_json(F.struct(F.lit("moderate").alias("stress_level"), F.lit("mock").alias("main_weakness"),
                                 F.lit("mock").alias("main_strength"), F.lit("mock").alias("reasoning")))
    else:
        val = F.to_json(F.struct((F.rand(SEED) * 0.6).alias("probability_delay15"), F.lit("mock").alias("reason")))
    return df.withColumn(out_col, val).withColumn(f"{out_col}_error", F.lit(None).cast("string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1. Smoke test

# COMMAND ----------

if IS_DATABRICKS:
    print(spark.sql(f"SELECT ai_query('{ENDPOINT}', 'In one sentence: what does a 15-minute flight delay mean in BTS data?') AS a").first().a)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2. Naive attempt: can the LLM simply predict delays?
# MAGIC 200 test-set flights (100 that were delayed 15+, 100 that were not), described in plain English
# MAGIC with the same information the advance-notice model (feature set B) had. The LLM returns a
# MAGIC probability; we score it with ROC AUC on the same 200 flights as our GBT.

# COMMAND ----------

pred = spark.table(T("gold_model_predictions"))
sample = (pred.filter("label = 1").orderBy(F.rand(SEED)).limit(100)
          .unionByName(pred.filter("label = 0").orderBy(F.rand(SEED)).limit(100)))
days = ["", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
day_name = F.element_at(F.array(*[F.lit(d) for d in days[1:]]), F.col("DayOfWeek").cast("int"))
sample = sample.withColumn("prompt", txt(
    F.lit("You are an airline operations analyst. Estimate the probability (0 to 1) that this U.S. domestic "
          "flight departs 15 or more minutes late. Flight: carrier "), F.col("Reporting_Airline"),
    F.lit(", from "), F.col("Origin"), F.lit(" to "), F.col("Dest"), F.lit(", "), day_name, F.lit(" "),
    F.date_format("FlightDate", "MMMM d, yyyy"), F.lit(", scheduled departure hour "), F.col("dep_hour"),
    F.lit(", this is the aircraft's leg number "), F.coalesce(F.col("leg_of_day").cast("string"), F.lit("?")),
    F.lit(" of the day, "), F.col("origin_hour_flights"), F.lit(" flights scheduled from the origin that hour. "
          "Weather at origin that day: thunder "), F.when(F.col("o_thunder") == 1, "yes").otherwise("no"),
    F.lit(", precipitation "), F.round("o_prcp_mm", 1), F.lit(" mm, peak gust "), F.round("o_wind_gust_ms", 1),
    F.lit(" m/s. Destination thunder: "), F.when(F.col("d_thunder") == 1, "yes").otherwise("no"), F.lit(".")))
naive_schema = {"type": "object", "additionalProperties": False, "required": ["probability_delay15", "reason"],
                "properties": {"probability_delay15": {"type": "number"}, "reason": {"type": "string"}}}
naive = ai(sample, "prompt", "llm_json", naive_schema)
naive = naive.withColumn("llm", F.from_json("llm_json", "probability_delay15 double, reason string")) \
             .withColumn("p_llm", F.col("llm.probability_delay15")).drop("llm")
save(naive, "ai_naive_predictions")

from pyspark.ml.evaluation import BinaryClassificationEvaluator
nv = spark.table(T("ai_naive_predictions")).filter("p_llm IS NOT NULL")
ev = lambda col_: BinaryClassificationEvaluator(labelCol="label", rawPredictionCol=col_, metricName="areaUnderROC").evaluate(  # noqa: E731
    nv.withColumn("label", F.col("label").cast("double")))
print(f"answered: {nv.count()} of 200")
print(f"ROC AUC on the same 200 flights  ->  LLM: {ev('p_llm'):.3f}   our GBT: {ev('p_delay15'):.3f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the disruption-day fact sheets
# MAGIC An airport-day counts as a disruption when at least 150 flights left that day and at least 45% of
# MAGIC them were 15+ minutes late. We rank by "excess delayed flights" (delayed flights above the
# MAGIC airport's normal rate) so that big hubs and big events come first, and keep the top 80.
# MAGIC For each day we hand the LLM only facts from our own tables: delay rate, the five BTS cause
# MAGIC shares, observed weather, cancellations, which carrier was hit hardest, and the delay rate
# MAGIC across the whole country that day (to tell a local event from a national one).

# COMMAND ----------

adw = spark.table(T("gold_airport_daily_weather"))
normal = adw.groupBy("Origin").agg(F.avg("dep_delay15_rate").alias("normal_rate"))
national = (spark.table(T("gold_flights")).groupBy("FlightDate")
            .agg(F.avg("DepDel15").alias("national_rate"), F.countDistinct("Origin").alias("_a")).drop("_a"))
gf = spark.table(T("gold_flights"))
car_day = (gf.groupBy("Origin", "FlightDate", "Reporting_Airline")
           .agg(F.count("*").alias("n"), F.avg("DepDel15").alias("r"))
           .filter("n >= 20"))
worst_car = (car_day.withColumn("rk", F.row_number().over(
                 Window.partitionBy("Origin", "FlightDate").orderBy(F.desc("r"))))
             .filter("rk = 1").select("Origin", "FlightDate", F.col("Reporting_Airline").alias("worst_carrier"),
                                      F.col("r").alias("worst_carrier_rate"), F.col("n").alias("worst_carrier_flights")))
canc_car = (spark.table(T("silver_cancelled_diverted")).groupBy("FlightDate", "Reporting_Airline")
            .agg(F.sum("Cancelled").alias("c")).withColumn("rk", F.row_number().over(
                Window.partitionBy("FlightDate").orderBy(F.desc("c"))))
            .filter("rk = 1").select("FlightDate", F.col("Reporting_Airline").alias("top_cancel_carrier_us"),
                                     F.col("c").alias("top_cancel_carrier_us_cancellations")))
CAUSES = ["CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay"]
tot = sum(F.col(c) for c in CAUSES)
ev_days = (adw.join(normal, "Origin").join(national, "FlightDate").join(worst_car, ["Origin", "FlightDate"], "left")
           .join(canc_car, "FlightDate", "left")
           .filter((F.col("flights") >= MIN_FLIGHTS) & (F.col("dep_delay15_rate") >= 0.45))
           .withColumn("excess_delayed", (F.col("dep_delay15_rate") - F.col("normal_rate")) * F.col("flights"))
           .orderBy(F.desc("excess_delayed")).limit(80))
for c in CAUSES:
    ev_days = ev_days.withColumn(f"{c}_pct", F.round(F.col(c) / tot * 100, 0))

yn = lambda c: F.when(F.col(c) == 1, "yes").otherwise("no")  # noqa: E731
facts = txt(
    F.lit("Airport: "), F.col("Origin"), F.lit(". Date: "), F.date_format("FlightDate", "EEEE MMMM d, yyyy"),
    F.lit(". Departures: "), F.col("flights"), F.lit(", of which "), F.round(F.col("dep_delay15_rate") * 100, 0),
    F.lit("% left 15+ min late (this airport's 2024 normal: "), F.round(F.col("normal_rate") * 100, 0),
    F.lit("%; whole U.S. that day: "), F.round(F.col("national_rate") * 100, 0), F.lit("%). Cancellations: "),
    F.col("cancelled"), F.lit(". Delay minutes by BTS cause: carrier "), F.col("CarrierDelay_pct"),
    F.lit("%, weather "), F.col("WeatherDelay_pct"), F.lit("%, national air system "), F.col("NASDelay_pct"),
    F.lit("%, security "), F.col("SecurityDelay_pct"), F.lit("%, late-arriving aircraft "),
    F.col("LateAircraftDelay_pct"), F.lit("%. Observed weather at the airport: thunder: "), yn("thunder"),
    F.lit(", fog: "), yn("fog"), F.lit(", precipitation "), F.round("prcp_mm", 1), F.lit(" mm, snowfall "),
    F.coalesce(F.round("snow_mm", 0), F.lit(0)), F.lit(" mm, peak gust "), F.round("wind_gust_ms", 1),
    F.lit(" m/s, high "), F.round("tmax_c", 0), F.lit(" C, low "), F.round("tmin_c", 0),
    F.lit(" C. Hardest-hit carrier here: "), F.coalesce(F.col("worst_carrier"), F.lit("n/a")), F.lit(" ("),
    F.round(F.col("worst_carrier_rate") * 100, 0), F.lit("% late on "), F.col("worst_carrier_flights"),
    F.lit(" flights). Carrier with most cancellations nationwide that day: "),
    F.coalesce(F.col("top_cancel_carrier_us"), F.lit("n/a")), F.lit(" ("), F.col("top_cancel_carrier_us_cancellations"),
    F.lit(" cancellations)."))
ev_days = ev_days.withColumn("facts", facts)
save(ev_days, "ai_disruption_facts")
show(spark.table(T("ai_disruption_facts")).select("Origin", "FlightDate", "flights", "dep_delay15_rate", "facts"), 5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3. Prompt v1: free text (5 days)

# COMMAND ----------

v1 = (spark.table(T("ai_disruption_facts")).limit(5)
      .withColumn("prompt_v1", F.concat(F.lit("Why were flights delayed at this airport on this day? "), F.col("facts"))))
save(ai(v1, "prompt_v1", "answer_v1").select("Origin", "FlightDate", "answer_v1", "answer_v1_error"), "ai_v1_free_text")
show(spark.table(T("ai_v1_free_text")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4. Prompt v2 (final): structured label, evidence, and a separate "known event" field
# MAGIC What changed from v1 and why:
# MAGIC 1. **Fixed categories** (`responseFormat` with a JSON schema and an enum), so 80 answers can be counted
# MAGIC    and compared with the data.
# MAGIC 2. **Evidence first:** the model must classify from the numbers we give it and list which facts
# MAGIC    it used.
# MAGIC 3. **Outside knowledge kept apart:** the LLM may know about real 2024 events (hurricanes, outages),
# MAGIC    but that goes in `known_event` only, so we can verify it separately instead of letting it
# MAGIC    quietly drive the label.
# MAGIC 4. **Permission to say "unclear"**, which reduces confident guessing.

# COMMAND ----------

DRIVERS = ["local_thunderstorms", "winter_weather", "tropical_storm_or_hurricane", "fog_or_low_visibility",
           "airline_operational_or_IT_failure", "national_airspace_congestion", "cascade_from_upstream_delays", "unclear"]
v2_schema = {"type": "object", "additionalProperties": False,
             "required": ["primary_driver", "confidence", "known_event", "explanation", "evidence_used"],
             "properties": {
                 "primary_driver": {"type": "string", "enum": DRIVERS},
                 "confidence": {"type": "string", "enum": ["low", "medium", "high"]},
                 "known_event": {"type": "string"},
                 "explanation": {"type": "string"},
                 "evidence_used": {"type": "array", "items": {"type": "string"}}}}
INSTR = ("You are an airline operations analyst. Classify the main driver of this airport's delay spike. "
         "Base primary_driver ONLY on the facts below. Hints: weather observed at the airport together with a high "
         "weather or national-air-system share points to weather; one carrier far worse than others, or one carrier "
         "with mass cancellations nationwide, points to an airline operational or IT failure; a high late-aircraft "
         "share with calm local weather points to delays cascading in from other airports; a national delay rate "
         "almost as high as this airport's points to a network-wide event. If the facts conflict, use 'unclear'. "
         "In known_event, name a real-world event on this date ONLY if you are confident it happened (for example a "
         "named storm or a widely reported outage); otherwise write 'none'. Keep explanation under 40 words. "
         "Facts: ")
v2 = spark.table(T("ai_disruption_facts")).withColumn("prompt_v2", F.concat(F.lit(INSTR), F.col("facts")))
lab = ai(v2, "prompt_v2", "label_json", v2_schema)
lab = (lab.withColumn("j", F.from_json("label_json", "primary_driver string, confidence string, known_event string, "
                                                     "explanation string, evidence_used array<string>"))
       .select("Origin", "FlightDate", "Month", "flights", "dep_delay15_rate", "normal_rate", "national_rate",
               "cancelled", "thunder", "fog", "snow_day", "heavy_rain", "strong_gust", "weather_severity",
               "worst_carrier", "worst_carrier_rate", "top_cancel_carrier_us", "excess_delayed",
               *[f"{c}_pct" for c in CAUSES], "facts", "j.*", "label_json_error"))
save(lab, "gold_ai_disruption_labels")
show(spark.table(T("gold_ai_disruption_labels")).select("Origin", "FlightDate", "primary_driver", "confidence",
                                                        "known_event", "explanation"), 25)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5. Check the LLM against the data
# MAGIC A simple rule-based label built from the same facts acts as a second opinion. Where the two agree
# MAGIC we can be confident; where they disagree we read the case. We also count how often the LLM
# MAGIC claims a weather cause on a day with no weather observed (a sign of guessing).

# COMMAND ----------

L = spark.table(T("gold_ai_disruption_labels"))
rule = (F.when(F.col("snow_day") == 1, "winter_weather")
        .when(F.col("thunder") == 1, "local_thunderstorms")
        .when((F.col("worst_carrier_rate") - F.col("dep_delay15_rate") > 0.25), "airline_operational_or_IT_failure")
        .when(F.col("national_rate") >= 0.8 * F.col("dep_delay15_rate"), "national_or_cascade")
        .when(F.col("LateAircraftDelay_pct") >= 50, "national_or_cascade")
        .otherwise("unclear"))
llm_group = F.when(F.col("primary_driver").isin("national_airspace_congestion", "cascade_from_upstream_delays"),
                   "national_or_cascade").when(F.col("primary_driver") == "tropical_storm_or_hurricane",
                                               "local_thunderstorms").otherwise(F.col("primary_driver"))
val = (L.withColumn("rule_label", rule).withColumn("llm_group", llm_group)
       .withColumn("agree", (F.col("rule_label") == F.col("llm_group")).cast("int"))
       .withColumn("weather_claim_without_weather",
                   (F.col("primary_driver").isin("local_thunderstorms", "winter_weather", "fog_or_low_visibility") &
                    (F.col("weather_severity") == 0)).cast("int")))
save(val.select("Origin", "FlightDate", "primary_driver", "llm_group", "rule_label", "agree", "confidence",
                "weather_claim_without_weather", "known_event", "explanation"), "gold_ai_label_validation")
summary = val.agg(F.count("*").alias("days_labelled"), F.avg("agree").alias("agreement_with_rule"),
                  F.sum("weather_claim_without_weather").alias("weather_claims_without_weather"),
                  F.sum(F.col("label_json_error").isNotNull().cast("int")).alias("llm_errors"),
                  F.sum((F.col("known_event") != "none").cast("int")).alias("days_with_known_event"))
show(summary)
show(val.groupBy("confidence").agg(F.count("*").alias("n"), F.avg("agree").alias("agreement")))

# COMMAND ----------

by_month = (spark.table(T("gold_ai_disruption_labels")).groupBy("Month", "primary_driver")
            .agg(F.count("*").alias("disruption_days"), F.sum("excess_delayed").alias("excess_delayed_flights"))
            .orderBy("Month", F.desc("excess_delayed_flights")))
save(by_month, "gold_ai_driver_by_month")
show(by_month, 40)
show(spark.table(T("gold_ai_disruption_labels")).filter("known_event != 'none'")
     .groupBy("known_event").agg(F.count("*").alias("airport_days"), F.collect_set("Origin").alias("airports"),
                                 F.min("FlightDate").alias("first_day")).orderBy("first_day"), 30)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5b. What the check revealed, and prompt v3
# MAGIC Prompt v2 agreed with the rule-based check on only 30% of days. Reading the disagreements showed two
# MAGIC different problems:
# MAGIC 1. **The LLM trusted the BTS cause codes too much.** On 29 days with thunderstorms observed at the airport it
# MAGIC    answered "cascade_from_upstream_delays", because late-aircraft minutes were large and weather minutes small.
# MAGIC    Notebook 04 showed why that is misleading: airlines code most storm delays as NAS or late aircraft.
# MAGIC 2. **The rule was too crude on the Delta meltdown days (July 19 to 23).** It said "thunderstorms" whenever
# MAGIC    thunder was observed, while the LLM correctly saw that Delta was both the hardest-hit carrier and the
# MAGIC    top canceller nationwide on a bad day for the whole country.
# MAGIC
# MAGIC Prompt v3 adds the domain knowledge the model was missing (how airlines code storm delays, and how to recognise
# MAGIC one airline's meltdown), and the rule gets the airline check first. v2 is kept as `gold_ai_disruption_labels_v2`
# MAGIC so both versions can be compared on the same, fairer rule.

# COMMAND ----------

save(spark.table(T("gold_ai_disruption_labels")), "gold_ai_disruption_labels_v2")

V3_INSTR = ("You are an airline operations analyst. Classify the main driver of this airport's delay spike using only the "
            "facts below. Domain notes, in order of priority: (1) If the carrier with the most cancellations nationwide is "
            "also the hardest-hit carrier at this airport, and the whole U.S. had a bad day, that airline's own operational or "
            "IT failure is the most likely driver, even if there was some weather. (2) Airlines code most storm delays as "
            "'national air system' or 'late-arriving aircraft', not as 'weather', so a small weather share does NOT rule "
            "weather out: if thunder, fog, snow or heavy rain was observed at the airport and this airport was much worse than "
            "the national rate, choose the matching weather category. (3) If the national late rate is almost as high as "
            "this airport's, choose national_airspace_congestion. (4) Choose cascade_from_upstream_delays only when the local "
            "weather was calm and late-arriving aircraft is the largest cause. (5) If the facts conflict, use 'unclear'. "
            "In known_event, name a real-world event on this date only if you are confident it happened (for example a named "
            "storm or a widely reported outage); otherwise write 'none'. Keep explanation under 40 words. Facts: ")
v3 = spark.table(T("ai_disruption_facts")).withColumn("prompt_v3", F.concat(F.lit(V3_INSTR), F.col("facts")))
lab3 = ai(v3, "prompt_v3", "label_json", v2_schema)
lab3 = (lab3.withColumn("j", F.from_json("label_json", "primary_driver string, confidence string, known_event string, "
                                                       "explanation string, evidence_used array<string>"))
        .select("Origin", "FlightDate", "Month", "flights", "dep_delay15_rate", "normal_rate", "national_rate",
                "cancelled", "thunder", "fog", "snow_day", "heavy_rain", "strong_gust", "weather_severity",
                "worst_carrier", "worst_carrier_rate", "top_cancel_carrier_us", "excess_delayed",
                *[f"{c}_pct" for c in CAUSES], "facts", "j.*", "label_json_error"))
save(lab3, "gold_ai_disruption_labels")

# The fairer second opinion: airline meltdown first, then snow, then thunder, then network-wide or cascade.
rule3 = (F.when((F.col("worst_carrier") == F.col("top_cancel_carrier_us")) & (F.col("national_rate") >= 0.35),
                "airline_operational_or_IT_failure")
         .when(F.col("worst_carrier_rate") - F.col("dep_delay15_rate") > 0.25, "airline_operational_or_IT_failure")
         .when(F.col("snow_day") == 1, "winter_weather")
         .when(F.col("thunder") == 1, "local_thunderstorms")
         .when(F.col("national_rate") >= 0.8 * F.col("dep_delay15_rate"), "national_or_cascade")
         .when(F.col("LateAircraftDelay_pct") >= 50, "national_or_cascade")
         .otherwise("unclear"))


def validate(df):
    return (df.withColumn("rule_label", rule3).withColumn("llm_group", llm_group)
            .withColumn("agree", (F.col("rule_label") == F.col("llm_group")).cast("int"))
            .withColumn("weather_claim_without_weather",
                        (F.col("primary_driver").isin("local_thunderstorms", "winter_weather", "fog_or_low_visibility") &
                         (F.col("weather_severity") == 0)).cast("int")))


v2_check = validate(spark.table(T("gold_ai_disruption_labels_v2")))
v3_check = validate(spark.table(T("gold_ai_disruption_labels")))
save(v3_check.select("Origin", "FlightDate", "primary_driver", "llm_group", "rule_label", "agree", "confidence",
                     "weather_claim_without_weather", "known_event", "explanation"), "gold_ai_label_validation")
cmp = (v2_check.agg(F.lit("v2").alias("prompt"), F.avg("agree").alias("agreement_with_rule"),
                    F.sum("weather_claim_without_weather").alias("weather_claims_without_weather"),
                    F.sum((F.col("known_event") != "none").cast("int")).alias("days_with_known_event"))
       .unionByName(v3_check.agg(F.lit("v3").alias("prompt"), F.avg("agree").alias("agreement_with_rule"),
                                 F.sum("weather_claim_without_weather").alias("weather_claims_without_weather"),
                                 F.sum((F.col("known_event") != "none").cast("int")).alias("days_with_known_event"))))
save(cmp, "gold_ai_prompt_comparison")
show(cmp)
show(v3_check.groupBy("primary_driver", "rule_label").count().orderBy(F.desc("count")), 40)

by_month = (spark.table(T("gold_ai_disruption_labels")).groupBy("Month", "primary_driver")
            .agg(F.count("*").alias("disruption_days"), F.sum("excess_delayed").alias("excess_delayed_flights"))
            .orderBy("Month", F.desc("excess_delayed_flights")))
save(by_month, "gold_ai_driver_by_month")
show(spark.table(T("gold_ai_disruption_labels")).filter("known_event != 'none'")
     .select("Origin", "FlightDate", "primary_driver", "known_event", "explanation").orderBy("FlightDate"), 30)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6. Blind carrier review (Use Case 1 carriers, the professor's bankruptcy question)
# MAGIC The LLM sees each carrier's operational scorecard with the **name removed** ("Carrier A"..."Carrier O")
# MAGIC so it cannot lean on what it already knows about Spirit's 2024 bankruptcy. It rates
# MAGIC operational stress from the numbers alone. Afterwards we un-blind and see where Spirit (NK) landed.
# MAGIC This is a case study with one bankruptcy, not a validated predictor.

# COMMAND ----------

sc = spark.table(T("gold_carrier_scorecard"))
trend = (spark.table(T("gold_carrier_monthly"))
         .groupBy("Reporting_Airline")
         .agg(F.avg(F.when(F.col("Month") <= 6, F.col("flights"))).alias("h1_flights"),
              F.avg(F.when(F.col("Month") >= 7, F.col("flights"))).alias("h2_flights"),
              F.avg(F.when(F.col("Month") <= 6, F.col("arr_delay15_rate"))).alias("h1_delay"),
              F.avg(F.when(F.col("Month") >= 7, F.col("arr_delay15_rate"))).alias("h2_delay")))
sc = (sc.join(trend, "Reporting_Airline", "left")
      .withColumn("blind_id", F.concat(F.lit("Carrier "), F.element_at(F.array(*[F.lit(chr(65 + i)) for i in range(26)]),
                                                                       F.row_number().over(Window.orderBy(F.rand(SEED)))))))
pct = lambda c: F.round(F.col(c) * 100, 1)  # noqa: E731
sc = sc.withColumn("prompt", txt(
    F.lit("You review U.S. airline operational data for 2024 (not financial data). Rate this carrier's operational "
          "stress as low, moderate or high compared with a typical U.S. carrier (typical: about 20% of arrivals 15+ "
          "min late, 1 to 2% cancelled). Use only these numbers. "), F.col("blind_id"),
    F.lit(": share of U.S. flights "), pct("share_of_us_flights"), F.lit("%; arrivals 15+ min late "),
    pct("arr_delay15_rate"), F.lit("%; cancelled "), pct("cancel_rate"), F.lit("%; when an inbound plane is 15+ min late, "
    "the next departure still leaves on time "), pct("absorb_rate"), F.lit("% of the time; each inbound delay minute adds "),
    F.round("carryover_slope_raw", 2), F.lit(" minutes to the next departure; arrivals early "),
    pct("early_arrival_share"), F.lit("%; carrier-caused share of delay minutes "), pct("carrier_cause_share"),
    F.lit("%; average monthly flights first half vs second half of 2024: "), F.round("h1_flights", 0), F.lit(" vs "),
    F.round("h2_flights", 0), F.lit("; late-arrival rate first half vs second half: "),
    F.round(F.col("h1_delay") * 100, 1), F.lit("% vs "), F.round(F.col("h2_delay") * 100, 1), F.lit("%.")))
cr_schema = {"type": "object", "additionalProperties": False,
             "required": ["stress_level", "main_weakness", "main_strength", "reasoning"],
             "properties": {"stress_level": {"type": "string", "enum": ["low", "moderate", "high"]},
                            "main_weakness": {"type": "string"}, "main_strength": {"type": "string"},
                            "reasoning": {"type": "string"}}}
cr = ai(sc, "prompt", "review_json", cr_schema)
cr = (cr.withColumn("j", F.from_json("review_json", "stress_level string, main_weakness string, main_strength string, reasoning string"))
      .select("blind_id", "Reporting_Airline", "carrier_name", "carrier_group", "share_of_us_flights", "arr_delay15_rate",
              "cancel_rate", "absorb_rate", "h1_flights", "h2_flights", "resilience_rank_avg", "j.*", "prompt"))
save(cr, "gold_ai_carrier_review")
show(spark.table(T("gold_ai_carrier_review")).select("blind_id", "Reporting_Airline", "carrier_name", "stress_level",
                                                     "main_weakness", "resilience_rank_avg").orderBy("stress_level"), 20)
