# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Modeling: Spark ML for both research questions
# MAGIC
# MAGIC **Task A (Use Case 2): will this departure be 15+ minutes late?** Binary classification on
# MAGIC `DepDel15`. We compare three feature sets that match three moments in time:
# MAGIC
# MAGIC | Feature set | What it contains | When you would know it |
# MAGIC |---|---|---|
# MAGIC | A. schedule | carrier, airports, month, weekday, hour, distance, congestion counts, leg of day, planned turn buffer | when the schedule is published |
# MAGIC | B. schedule + weather | A plus origin and destination weather (secondary data) | the day before, from a forecast |
# MAGIC | C. schedule + weather + inbound | B plus how late the plane's previous leg was | at the gate, about an hour before departure |
# MAGIC
# MAGIC and three algorithms: logistic regression (baseline), random forest, gradient-boosted trees.
# MAGIC
# MAGIC **Task B (Use Case 1): once a plane arrives late, how much of that lateness does the next
# MAGIC departure inherit?** Regression on aircraft turns with an inbound delay of 15+ minutes.
# MAGIC Linear regression (to read the slope and the value of a longer turn buffer) versus GBT.
# MAGIC
# MAGIC **Split:** by time, not at random. Train on January to August, tune on September, test on
# MAGIC October to December. A random split would let the model see the same storm day in both train
# MAGIC and test, which inflates the scores.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.regression import LinearRegression, GBTRegressor
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.functions import vector_to_array
import time

try:
    dbutils.widgets.text("sample_frac", "0.15")
    SAMPLE_FRAC = float(dbutils.widgets.get("sample_frac"))
except Exception:
    SAMPLE_FRAC = 0.15
try:
    import mlflow
    HAVE_MLFLOW = True
except ImportError:
    HAVE_MLFLOW = False
print(f"sample_frac={SAMPLE_FRAC}  mlflow={HAVE_MLFLOW}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare the model table
# MAGIC Rows: completed flights departing one of the 37 airports with weather data. Nulls get explicit
# MAGIC handling instead of being dropped, because they carry meaning: a missing previous-leg delay
# MAGIC means "first flight of the day", so we fill 0 and add `has_prev_leg`.

# COMMAND ----------

CAT = ["Reporting_Airline", "Origin", "Dest"]
SCHED = ["Month", "DayOfWeek", "dep_hour", "arr_hour", "Distance", "CRSElapsedTime", "origin_hour_flights",
         "dest_hour_flights", "origin_day_flights", "leg_of_day", "legs_that_day", "sched_turn_min", "is_weekend"]
WX = [f"{p}_{c}" for p in ("o", "d") for c in ["prcp_mm", "snow_mm", "tmax_c", "tmin_c", "wind_avg_ms",
      "wind_gust_ms", "thunder", "fog", "heavy_rain", "snow_day", "ice_or_hail", "strong_gust", "weather_severity"]] \
     + ["has_dest_weather"]
INBOUND = ["prev_arr_delay", "prev_dep_delay", "has_prev_leg"]
FEATURE_SETS = {"A_schedule": SCHED, "B_schedule_weather": SCHED + WX, "C_sched_weather_inbound": SCHED + WX + INBOUND}

src = (spark.table(T("gold_flights_weather"))
       .filter("has_origin_weather = 1")
       .withColumn("has_prev_leg", F.col("prev_arr_delay").isNotNull().cast("int"))
       .withColumn("label", F.col("DepDel15").cast("double")))
fill = {c: 0.0 for c in WX + ["prev_arr_delay", "prev_dep_delay", "leg_of_day", "legs_that_day"]}
fill["sched_turn_min"] = -1.0  # -1 = no earlier leg that day (not the same as a 0-minute turn)
src = src.fillna(fill).fillna({"CRSElapsedTime": 0.0})
for c in SCHED + WX + INBOUND:
    src = src.withColumn(c, F.col(c).cast("double"))

keep = ["label", "DepDelay", "FlightDate", "Tail_Number", "Flight_Number_Reporting_Airline"] + CAT + SCHED + WX + INBOUND
data = src.select(*keep).sample(fraction=SAMPLE_FRAC, seed=SEED)
train = data.filter("Month <= 8")
valid = data.filter("Month = 9")
test = data.filter("Month >= 10")
counts = {k: v.count() for k, v in [("train", train), ("valid", valid), ("test", test)]}
pos = {k: v.agg(F.avg("label")).first()[0] for k, v in [("train", train), ("valid", valid), ("test", test)]}
print("rows:", counts)
print("share delayed 15+:", {k: round(v, 3) for k, v in pos.items()})

# Class weights for logistic regression: delayed flights are the minority (about 1 in 5).
w_pos = (1 - pos["train"]) / pos["train"]
train = train.withColumn("w", F.when(F.col("label") == 1, F.lit(w_pos)).otherwise(F.lit(1.0)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared helpers: pipelines, metrics, threshold choice
# MAGIC Accuracy is misleading here (predicting "never late" is about 80% accurate), so we report
# MAGIC ROC AUC, PR AUC (better for an imbalanced target), and precision, recall and F1 at a threshold
# MAGIC chosen on the September validation month to maximize F1.

# COMMAND ----------

indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT]


def build(algo, feats):
    if algo == "logreg":
        ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in CAT], outputCols=[f"{c}_ohe" for c in CAT], handleInvalid="keep")
        va = VectorAssembler(inputCols=[f"{c}_ohe" for c in CAT] + feats, outputCol="raw", handleInvalid="keep")
        sc = StandardScaler(inputCol="raw", outputCol="features")
        clf = LogisticRegression(featuresCol="features", labelCol="label", weightCol="w", maxIter=50, regParam=0.01)
        return Pipeline(stages=indexers + [ohe, va, sc, clf])
    va = VectorAssembler(inputCols=[f"{c}_idx" for c in CAT] + feats, outputCol="features", handleInvalid="keep")
    if algo == "rf":
        clf = RandomForestClassifier(labelCol="label", numTrees=40, maxDepth=10, maxBins=400, seed=SEED,
                                     subsamplingRate=0.7)
    else:
        clf = GBTClassifier(labelCol="label", maxIter=algo[1], maxDepth=algo[2], maxBins=400, stepSize=0.1, seed=SEED)
    return Pipeline(stages=indexers + [va, clf])


auc_roc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
auc_pr = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")


def p1(df):
    return df.withColumn("p", vector_to_array("probability")[1])


def best_threshold(pred):
    """Pick the probability cut-off that maximizes F1 on the validation month."""
    pp = p1(pred).select("label", "p")
    best = (0.5, -1.0)
    for t in [x / 100 for x in range(10, 91, 5)]:
        r = pp.agg(F.sum(((F.col("p") >= t) & (F.col("label") == 1)).cast("int")).alias("tp"),
                   F.sum(((F.col("p") >= t) & (F.col("label") == 0)).cast("int")).alias("fp"),
                   F.sum(((F.col("p") < t) & (F.col("label") == 1)).cast("int")).alias("fn")).first()
        f1 = 2 * r.tp / max(2 * r.tp + r.fp + r.fn, 1)
        if f1 > best[1]:
            best = (t, f1)
    return best[0]


def scores(pred, t):
    pp = p1(pred)
    r = pp.agg(F.sum(((F.col("p") >= t) & (F.col("label") == 1)).cast("int")).alias("tp"),
               F.sum(((F.col("p") >= t) & (F.col("label") == 0)).cast("int")).alias("fp"),
               F.sum(((F.col("p") < t) & (F.col("label") == 1)).cast("int")).alias("fn"),
               F.sum(((F.col("p") < t) & (F.col("label") == 0)).cast("int")).alias("tn")).first()
    prec = r.tp / max(r.tp + r.fp, 1)
    rec = r.tp / max(r.tp + r.fn, 1)
    return {"roc_auc": auc_roc.evaluate(pred), "pr_auc": auc_pr.evaluate(pred), "threshold": t,
            "precision": prec, "recall": rec, "f1": 2 * prec * rec / max(prec + rec, 1e-9),
            "accuracy": (r.tp + r.tn) / max(r.tp + r.tn + r.fp + r.fn, 1)}


results, fitted = [], {}


def run(name, algo, fs):
    t0 = time.time()
    model = build(algo, FEATURE_SETS[fs]).fit(train)
    secs = time.time() - t0
    thr = best_threshold(model.transform(valid))
    res = {"model": name, "feature_set": fs, "train_seconds": round(secs, 1), **scores(model.transform(test), thr)}
    results.append(res)
    fitted[(name, fs)] = model
    print({k: (round(v, 4) if isinstance(v, float) else v) for k, v in res.items()})
    if HAVE_MLFLOW:
        try:
            with mlflow.start_run(run_name=f"{name}__{fs}"):
                mlflow.log_params({"model": name, "feature_set": fs, "sample_frac": SAMPLE_FRAC})
                mlflow.log_metrics({k: v for k, v in res.items() if isinstance(v, (int, float))})
        except Exception as e:
            print("mlflow logging skipped:", type(e).__name__)
    return model

# COMMAND ----------

# MAGIC %md
# MAGIC ## Baseline: what a model has to beat
# MAGIC (1) Always say "on time". (2) The Phase 2 heat map as a lookup: predict the historical delay
# MAGIC rate of the flight's weekday and hour, learned on the training months.

# COMMAND ----------

base = pos["test"]
results.append({"model": "always_on_time", "feature_set": "none", "train_seconds": 0.0, "roc_auc": 0.5,
                "pr_auc": base, "threshold": 1.0, "precision": 0.0, "recall": 0.0, "f1": 0.0, "accuracy": 1 - base})
lookup = train.groupBy("DayOfWeek", "dep_hour").agg(F.avg("label").alias("p_lookup"))
lk = (test.join(lookup, ["DayOfWeek", "dep_hour"], "left").fillna({"p_lookup": pos["train"]})
      .withColumn("rawPrediction", F.col("p_lookup")))
lk_roc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC").evaluate(lk)
lk_pr = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR").evaluate(lk)
results.append({"model": "weekday_hour_lookup", "feature_set": "weekday+hour", "train_seconds": 0.0, "roc_auc": lk_roc,
                "pr_auc": lk_pr, "threshold": None, "precision": None, "recall": None, "f1": None, "accuracy": None})
print(f"lookup baseline ROC AUC {lk_roc:.3f}, PR AUC {lk_pr:.3f}, base rate {base:.3f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Round 1: same algorithm, three feature sets
# MAGIC Logistic regression is cheap, so it shows what each block of features adds on its own.

# COMMAND ----------

for fs in FEATURE_SETS:
    run("logreg", "logreg", fs)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Round 2: tree models on the advance-notice set (B) and the at-gate set (C)
# MAGIC Trees can use the raw airport and carrier indexes directly and find interactions such as
# MAGIC "evening flight at a thunderstorm airport". `maxBins=400` is required because there are about
# MAGIC 350 destination airports; with the default of 32 Spark refuses to train.
# MAGIC On serverless, one Spark ML model may not exceed 100 MB, so the forests stay moderate.

# COMMAND ----------

run("random_forest", "rf", "B_schedule_weather")
run("gbt_d5_i40", ("gbt", 40, 5), "B_schedule_weather")
run("gbt_d5_i40", ("gbt", 40, 5), "C_sched_weather_inbound")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Round 3: small tuning of GBT on the September validation month
# MAGIC Two extra settings (shallower and deeper). The winner is chosen on September only, then
# MAGIC reported on October to December, so the test months never influence the choice.

# COMMAND ----------

cands = {}
for d_, i_ in [(3, 60), (7, 40)]:
    m = build(("gbt", i_, d_), FEATURE_SETS["C_sched_weather_inbound"]).fit(train)
    cands[(d_, i_)] = auc_pr.evaluate(m.transform(valid))
    print(f"GBT depth {d_}, iters {i_}: validation PR AUC {cands[(d_, i_)]:.4f}")
cands[(5, 40)] = auc_pr.evaluate(fitted[("gbt_d5_i40", "C_sched_weather_inbound")].transform(valid))
bd, bi = max(cands, key=cands.get)
print("best on validation:", (bd, bi))
if (bd, bi) != (5, 40):
    run(f"gbt_d{bd}_i{bi}", ("gbt", bi, bd), "C_sched_weather_inbound")

# COMMAND ----------

res_df = spark.createDataFrame([{k: (float(v) if isinstance(v, (int, float)) and v is not None else v)
                                  for k, v in r.items()} for r in results],
                               "model string, feature_set string, train_seconds double, roc_auc double, pr_auc double, "
                               "threshold double, precision double, recall double, f1 double, accuracy double")
res_df = res_df.withColumn("test_base_rate", F.lit(base)).withColumn("sample_frac", F.lit(SAMPLE_FRAC))
save(res_df, "gold_model_results")
show(spark.table(T("gold_model_results")).orderBy(F.desc("pr_auc")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## What drives the predictions? Feature importance of the best GBT
# MAGIC Importance from the boosted trees for the at-gate model (C) and the advance-notice model (B).

# COMMAND ----------

imp_rows = []
for key in [k for k in fitted if k[0].startswith("gbt")]:
    m = fitted[key]
    names = [f"{c}_idx" for c in CAT] + FEATURE_SETS[key[1]]
    imps = m.stages[-1].featureImportances.toArray()
    imp_rows += [(key[0], key[1], n_, float(v)) for n_, v in zip(names, imps)]
imp = spark.createDataFrame(imp_rows, "model string, feature_set string, feature string, importance double")
save(imp, "gold_feature_importance")
show(imp.filter("feature_set = 'B_schedule_weather'").orderBy(F.desc("importance")), 15)
show(imp.filter("feature_set = 'C_sched_weather_inbound'").orderBy(F.desc("importance")), 15)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save test-set predictions of the advance-notice model (B) for the dashboard and for 06
# MAGIC Notebook 06 asks the LLM to explain flights the model flagged as high risk.

# COMMAND ----------

best_b = max([r for r in results if r["feature_set"] == "B_schedule_weather"], key=lambda r: r["pr_auc"])
mb = fitted[(best_b["model"], "B_schedule_weather")]
pred = (p1(mb.transform(test))
        .select("FlightDate", "Month", "Reporting_Airline", "Tail_Number", "Flight_Number_Reporting_Airline", "Origin",
                "Dest", "dep_hour", "DayOfWeek", "origin_hour_flights", "o_thunder", "o_prcp_mm", "o_wind_gust_ms",
                "o_snow_day", "d_thunder", "d_weather_severity", "o_weather_severity", "leg_of_day", "label",
                "DepDelay", F.col("p").alias("p_delay15"))
        .withColumn("model", F.lit(best_b["model"])))
save(pred, "gold_model_predictions")

# Calibration / risk table: do higher predicted risks really come true more often?
cal = (spark.table(T("gold_model_predictions"))
       .withColumn("risk_decile", F.least(F.floor(F.col("p_delay15") * 10), F.lit(9)))
       .groupBy("risk_decile").agg(F.count("*").alias("flights"), F.avg("p_delay15").alias("avg_predicted"),
                                   F.avg("label").alias("actual_delay15_rate"))
       .orderBy("risk_decile"))
save(cal, "gold_model_calibration")
show(cal)

# COMMAND ----------

# MAGIC %md
# MAGIC # Task B: how much inbound delay is passed on? (Use Case 1)
# MAGIC Rows are aircraft turns whose inbound leg arrived 15 to 300 minutes late. Target: departure delay
# MAGIC of the next leg. Naive baselines: "the full delay is passed on" (dep = inbound) and the Phase 2
# MAGIC rule (dep = 0.93 x inbound + 4).

# COMMAND ----------

turns = (spark.table(T("gold_rotation_pairs"))
         .filter("prev_arr_delay BETWEEN 15 AND 300 AND sched_turn_min IS NOT NULL")
         .join(spark.table(T("silver_weather_daily")).select(F.col("airport").alias("turn_airport"), "FlightDate",
                                                               F.col("thunder").alias("turn_thunder"),
                                                               F.col("weather_severity").alias("turn_wx_severity")),
               ["turn_airport", "FlightDate"], "left")
         .fillna({"turn_thunder": 0, "turn_wx_severity": 0})
         .withColumn("label", F.col("DepDelay").cast("double"))
         .sample(fraction=min(1.0, SAMPLE_FRAC * 2), seed=SEED))
for c in ["prev_arr_delay", "sched_turn_min", "leg_of_day", "dep_hour", "turn_thunder", "turn_wx_severity", "Month"]:
    turns = turns.withColumn(c, F.col(c).cast("double"))
t_train, t_test = turns.filter("Month <= 9"), turns.filter("Month >= 10")
NUM_B = ["prev_arr_delay", "sched_turn_min", "leg_of_day", "dep_hour", "turn_thunder", "turn_wx_severity"]
CAT_B = ["Reporting_Airline", "turn_airport"]
idx_b = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT_B]

lin = Pipeline(stages=[VectorAssembler(inputCols=NUM_B, outputCol="features"),
                       LinearRegression(labelCol="label", featuresCol="features")]).fit(t_train)
gbr = Pipeline(stages=idx_b + [VectorAssembler(inputCols=[f"{c}_idx" for c in CAT_B] + NUM_B, outputCol="features"),
                               GBTRegressor(labelCol="label", maxIter=40, maxDepth=5, maxBins=400, seed=SEED)]).fit(t_train)

ev = {m: RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName=m) for m in ["rmse", "mae", "r2"]}
rows_b = []
for name, df in [("full_pass_through (dep = inbound)", t_test.withColumn("prediction", F.col("prev_arr_delay"))),
                 ("phase2_rule (0.93 x inbound + 4)", t_test.withColumn("prediction", 0.93 * F.col("prev_arr_delay") + 4)),
                 ("linear_regression", lin.transform(t_test)),
                 ("gbt_regressor", gbr.transform(t_test))]:
    rows_b.append((name, *[float(ev[m].evaluate(df)) for m in ["rmse", "mae", "r2"]]))
absorb = spark.createDataFrame(rows_b, "model string, rmse double, mae double, r2 double")
save(absorb, "gold_absorption_results")
show(absorb)

coef = lin.stages[-1]
coef_df = spark.createDataFrame([(n_, float(v)) for n_, v in zip(NUM_B, coef.coefficients.toArray())] +
                                [("intercept", float(coef.intercept))], "term string, coefficient double")
save(coef_df, "gold_absorption_coefficients")
show(coef_df)
print("Read: coefficient on prev_arr_delay = share of each inbound minute passed on; "
      "coefficient on sched_turn_min = minutes of delay removed per extra minute of planned turn buffer.")
