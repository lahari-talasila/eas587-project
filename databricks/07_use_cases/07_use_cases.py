# Databricks notebook source
# MAGIC %md
# MAGIC # 07 Use cases: what did all of this tell us?
# MAGIC
# MAGIC Two use cases, each answered with evidence from the Gold, model and ai_query tables.
# MAGIC Every number printed here is computed from the tables, so re-running the pipeline updates it.
# MAGIC Figures are also saved as PNG files to `/Volumes/<catalog>/<schema>/raw/figures/` for the slides.
# MAGIC
# MAGIC - **UC1 Delay cascades and who stops them:** how does one late plane spread delay through the day and the
# MAGIC   network, what absorbs it, and which carriers handle it best once size is accounted for (including
# MAGIC   whether Spirit's 2024 bankruptcy shows up in its operations)?
# MAGIC - **UC2 Predicting 15+ minute departure delays, and explaining the worst days:** how early and how well can we
# MAGIC   see a delay coming, what does weather add, and what drove the biggest disruption days?

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import functions as F

FIG_DIR = f"{RAW_ROOT}/figures"
os.makedirs(FIG_DIR, exist_ok=True)
for f_old in os.listdir(FIG_DIR):  # figures from the earlier three-use-case layout
    if f_old.startswith("uc3_"):
        os.remove(f"{FIG_DIR}/{f_old}")
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False, "font.size": 10})
GROUP_COLORS = {"Big 4": "#2a6f97", "Mid-size": "#61a5c2", "Ultra low cost": "#e07a5f", "Regional": "#81b29a"}
findings = []


def tbl(name):
    return spark.table(T(name)).toPandas()


def savefig(fig, name):
    fig.tight_layout()
    fig.savefig(f"{FIG_DIR}/{name}.png", dpi=150)
    plt.show() if IS_DATABRICKS else None
    plt.close(fig)


def note(uc, text):
    findings.append((uc, text))
    print(f"[{uc}] {text}")

# COMMAND ----------

# MAGIC %md
# MAGIC # UC1 Delay cascades and who stops them
# MAGIC Part A: how delays travel. Part B (further down): which carriers absorb them.
# MAGIC ### 1a. The 0.93 by carrier, big versus small

# COMMAND ----------

cb = tbl("gold_carryover_by_carrier")
allrow = cb[cb.Reporting_Airline == "ALL"].iloc[0]
c = cb[cb.Reporting_Airline != "ALL"].dropna(subset=["carryover_slope_raw"]).sort_values("carryover_slope_raw")
fig, ax = plt.subplots(1, 2, figsize=(12, 4.5))
ax[0].barh(c.Reporting_Airline, c.carryover_slope_raw, color=[GROUP_COLORS.get(g, "grey") for g in c.carrier_group])
ax[0].axvline(allrow.carryover_slope_raw, color="k", ls="--", lw=1)
ax[0].set(title="Minutes passed on per minute of inbound delay\n(turns with inbound 15-240 min late)",
          xlabel="carry-over slope")
from matplotlib.patches import Patch
ax[0].legend(handles=[Patch(color=col, label=g) for g, col in GROUP_COLORS.items()] +
             [plt.Line2D([], [], color="k", ls="--", label="all carriers")], fontsize=8, loc="lower left")
c2 = c.sort_values("absorb_rate")
ax[1].barh(c2.Reporting_Airline, c2.absorb_rate * 100, color=[GROUP_COLORS.get(g, "grey") for g in c2.carrier_group])
ax[1].set(title="Share of late inbound planes (15+ min)\nthat still depart on time", xlabel="% absorbed")
savefig(fig, "uc1_carryover_by_carrier")
grp = c.groupby("carrier_group").apply(lambda d: pd.Series({
    "slope": (d.carryover_slope_raw * d.late_inbound_turns).sum() / d.late_inbound_turns.sum(),
    "absorb": (d.absorb_rate * d.late_inbound_turns).sum() / d.late_inbound_turns.sum()}))
note("UC1", f"Across all carriers, each minute of inbound delay (15-240 min) adds {allrow.carryover_slope_raw:.2f} min to the "
     f"next departure (bin-median method: {allrow.carryover_slope_binned:.2f}; Phase 2: 0.93). Only "
     f"{allrow.absorb_rate:.0%} of planes that arrive 15+ min late still leave on time.")
note("UC1", "By carrier group, carry-over slope / absorb rate: " +
     "; ".join(f"{g}: {r.slope:.2f} / {r.absorb:.0%}" for g, r in grp.iterrows()) +
     f". Lowest slope: {c.iloc[0].Reporting_Airline} ({c.iloc[0].carryover_slope_raw:.2f}); "
     f"highest: {c.iloc[-1].Reporting_Airline} ({c.iloc[-1].carryover_slope_raw:.2f}).")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1b. Does a 30-minute delay grow through the day?

# COMMAND ----------

ch = tbl("gold_chain_growth")
fig, ax = plt.subplots(figsize=(8, 4.5))
for b, d in ch.groupby("first_leg_bucket"):
    d = d[d.flights >= 200].sort_values("leg_of_day")
    ax.plot(d.leg_of_day, d.median_dep_delay, "o-", label=f"first flight {b[3:]} min late")
ax.axhline(0, color="grey", lw=0.8)
ax.set(title="Median departure delay on each later leg, by how late the day's first flight left",
       xlabel="Leg of the day (same aircraft)", ylabel="Median departure delay (min)")
ax.legend(fontsize=8)
savefig(fig, "uc1_chain_growth")
b30 = ch[ch.first_leg_bucket == "c: 30-59"].sort_values("leg_of_day").set_index("leg_of_day")
if len(b30) >= 3:
    note("UC1", f"Planes whose first flight left 30-59 min late: median departure delay {b30.median_dep_delay.iloc[0]:.0f} min on leg 1, "
         f"{b30.median_dep_delay.iloc[1]:.0f} on leg 2, {b30.median_dep_delay.iloc[2]:.0f} on leg 3"
         + (f", {b30.median_dep_delay.iloc[-1]:.0f} by leg {b30.index[-1]}" if len(b30) > 3 else "") +
         ". If these numbers fall, the delay shrinks as turn buffers absorb it; if they rise, it grows.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1c. Turn buffers and early arrivals: what absorbs a delay?

# COMMAND ----------

pairs = spark.table(T("gold_rotation_pairs"))
turn = (pairs.filter("inbound_late15 = 1 AND sched_turn_min IS NOT NULL")
        .withColumn("turn_bin", F.when(F.col("sched_turn_min") < 45, "a <45").when(F.col("sched_turn_min") < 60, "b 45-59")
                    .when(F.col("sched_turn_min") < 90, "c 60-89").when(F.col("sched_turn_min") < 120, "d 90-119")
                    .otherwise("e 120+"))
        .groupBy("turn_bin").agg(F.count("*").alias("turns"), F.avg("absorbed").alias("absorb_rate"),
                                 F.percentile_approx("passed_on_min", 0.5).alias("median_passed_on_min"))
        .orderBy("turn_bin"))
save(turn, "gold_turn_buffer_effect")
tb = tbl("gold_turn_buffer_effect")
early = (pairs.groupBy("prev_early").agg(F.count("*").alias("turns"), F.avg("DepDel15").alias("dep_delay15_rate"),
                                          F.percentile_approx("DepDelay", 0.5).alias("median_dep_delay")).toPandas())
coef = tbl("gold_absorption_coefficients").set_index("term").coefficient
fig, ax = plt.subplots(figsize=(7, 4))
ax.bar(tb.turn_bin.str[2:], tb.absorb_rate * 100, color="#2a6f97")
ax.set(title="Late inbound planes that still leave on time, by planned turn time",
       xlabel="Scheduled minutes between inbound arrival and next departure", ylabel="% absorbed")
savefig(fig, "uc1_turn_buffer")
note("UC1", f"Turn buffer: {tb.absorb_rate.iloc[0]:.0%} of late inbound planes leave on time "
     f"with a planned turn under 45 min versus {tb.absorb_rate.iloc[-1]:.0%} with 120+ min. The regression puts it at "
     f"{-coef.get('sched_turn_min', float('nan')):.2f} min less departure delay per extra planned minute, "
     f"holding the inbound delay fixed (inbound coefficient {coef.get('prev_arr_delay', float('nan')):.2f}).")
e1 = early.set_index("prev_early")
if 1 in e1.index and 0 in e1.index:
    note("UC1", f"Early arrivals: when the inbound landed early, {e1.loc[1, 'dep_delay15_rate']:.0%} of next "
         f"departures were 15+ min late, versus {e1.loc[0, 'dep_delay15_rate']:.0%} after an on-time-or-late inbound.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1d. Connection cities and 1e. do tail numbers fly the same route?

# COMMAND ----------

cc = tbl("gold_connection_cities").sort_values("turns", ascending=False).head(20).sort_values("absorb_rate")
fig, ax = plt.subplots(figsize=(7, 6))
ax.barh(cc.turn_airport, cc.absorb_rate * 100, color="#81b29a")
ax.set(title="20 busiest turn airports: % of late inbound planes\nthat still depart on time", xlabel="% absorbed")
savefig(fig, "uc1_connection_cities")
note("UC1", f"Among the 20 busiest connection airports, {cc.iloc[-1].turn_airport} absorbs late inbound planes best "
     f"({cc.iloc[-1].absorb_rate:.0%}) and {cc.iloc[0].turn_airport} worst ({cc.iloc[0].absorb_rate:.0%}); "
     f"median scheduled turn at those two: {cc.iloc[-1].median_sched_turn_min:.0f} vs {cc.iloc[0].median_sched_turn_min:.0f} min.")

tr = tbl("gold_tail_route_buckets")
tails = spark.table(T("gold_tail_routes")).join(spark.table(T("gold_dim_carrier")), "Reporting_Airline", "left")
tg = (tails.groupBy("carrier_group").agg(F.count("*").alias("aircraft"),
                                         F.percentile_approx("distinct_routes", 0.5).alias("median_distinct_routes"),
                                         F.avg("top_route_share").alias("avg_top_route_share"),
                                         F.avg("repeat_day_share").alias("avg_repeat_day_share")).toPandas())
save(spark.createDataFrame(tg), "gold_tail_routes_by_group")
print(tr.to_string(index=False))
print(tg.to_string(index=False))
med_routes = tails.agg(F.percentile_approx("distinct_routes", 0.5)).first()[0]
rep = tails.agg(F.avg("repeat_day_share")).first()[0]
note("UC1", f"Same route? The median aircraft flew {med_routes} distinct routes in 2024, and on average {rep:.0%} of its days "
     f"repeat the previous day's exact sequence of legs. By carrier group: " +
     "; ".join(f"{r.carrier_group}: median {r.median_distinct_routes:.0f} routes, {r.avg_top_route_share:.0%} of flights on its top route"
               for r in tg.itertuples() if r.carrier_group) + ".")
trb = tr[tr.aircraft >= 20]  # a bucket with a handful of planes says nothing; report only real groups
if len(trb) >= 2:
    note("UC1", "Route loyalty vs delay absorption (late inbound planes that leave on time), groups with 20+ aircraft: " +
         "; ".join(f"{r.route_loyalty[3:]} ({r.aircraft:,} aircraft): {r.absorb_rate:.0%}" for r in trb.itertuples()) +
         f". Groups left out for being too small: {', '.join(tr[tr.aircraft < 20].route_loyalty.str[3:]) or 'none'}.")

# COMMAND ----------

# MAGIC %md
# MAGIC # UC2 Predicting 15+ minute departure delays

# COMMAND ----------

mr = tbl("gold_model_results")
mr["label"] = mr.model + "\n" + mr.feature_set.str.replace("_", " ")
m = mr.sort_values("pr_auc")
fig, ax = plt.subplots(figsize=(9, 5))
ax.barh(m.label, m.pr_auc, color=["#bbbbbb" if x in ("always_on_time", "weekday_hour_lookup") else "#2a6f97" for x in m.model])
ax.axvline(m.test_base_rate.iloc[0], color="#e07a5f", ls="--", lw=1, label="share delayed (random guess)")
ax.set(title="Test months Oct-Dec: PR AUC (higher is better)", xlabel="PR AUC")
ax.legend(fontsize=8)
savefig(fig, "uc2_model_comparison")
print(mr[["model", "feature_set", "roc_auc", "pr_auc", "precision", "recall", "f1", "threshold", "train_seconds"]].to_string(index=False))


def best(fs):
    d = mr[mr.feature_set == fs]
    return d.loc[d.pr_auc.idxmax()] if len(d) else None


A, B, C = best("A_schedule"), best("B_schedule_weather"), best("C_sched_weather_inbound")
lk = mr[mr.model == "weekday_hour_lookup"].iloc[0]
note("UC2", f"Schedule-only lookup (Phase 2 heat map) reaches PR AUC {lk.pr_auc:.3f} (ROC {lk.roc_auc:.3f}) against a base rate of "
     f"{lk.test_base_rate:.3f}. Best schedule-only model: {A.model} PR AUC {A.pr_auc:.3f}; adding weather: {B.model} {B.pr_auc:.3f}; "
     f"adding the inbound delay at the gate: {C.model} {C.pr_auc:.3f} (ROC {C.roc_auc:.3f}, precision {C.precision:.0%}, "
     f"recall {C.recall:.0%} at threshold {C.threshold:.2f}).")

fi = tbl("gold_feature_importance")
fb = fi[fi.feature_set == "B_schedule_weather"].groupby("feature").importance.mean().sort_values().tail(12)
fig, ax = plt.subplots(figsize=(7, 5))
ax.barh(fb.index, fb.values, color="#61a5c2")
ax.set(title="What the advance-notice model (B) relies on", xlabel="GBT feature importance")
savefig(fig, "uc2_feature_importance")
wx_share = fi[(fi.feature_set == "B_schedule_weather") & fi.feature.str.match(r"^[od]_")].groupby("model").importance.sum().max()
note("UC2", f"Weather features carry {wx_share:.0%} of the importance in the advance-notice GBT; top 3 features: "
     + ", ".join(fb.index[::-1][:3]) + ".")

we = tbl("gold_weather_effect")
w1 = we[we.flag == True].sort_values("lift_vs_all")  # noqa: E712
fig, ax = plt.subplots(figsize=(7, 4))
ax.barh(w1.condition, w1.dep_delay15_rate * 100, color="#e07a5f")
ax.axvline(we[we.flag == False].dep_delay15_rate.mean() * 100, color="k", ls="--", lw=1)  # noqa: E712
ax.set(title="Departures 15+ min late when the origin had...", xlabel="% delayed (dashed: days without it)")
savefig(fig, "uc2_weather_effect")
top_w = w1.iloc[-1]
note("UC2", f"Secondary data payoff: on {top_w.condition.replace('_', ' ')} days {top_w.dep_delay15_rate:.0%} of departures were 15+ min late "
     f"({top_w.lift_vs_all:.1f}x the overall rate).")

cw = tbl("gold_weather_cause_check").set_index("day_type")
if "thunderstorm day" in cw.index and "normal day" in cw.index:
    t_, n_ = cw.loc["thunderstorm day"], cw.loc["normal day"]
    note("UC2", f"Cause codes on thunderstorm days vs normal days: Weather {t_.WeatherDelay_share:.0%} vs {n_.WeatherDelay_share:.0%}, "
         f"NAS {t_.NASDelay_share:.0%} vs {n_.NASDelay_share:.0%}, late aircraft {t_.LateAircraftDelay_share:.0%} vs "
         f"{n_.LateAircraftDelay_share:.0%}, carrier {t_.CarrierDelay_share:.0%} vs {n_.CarrierDelay_share:.0%}. Even on storm days only "
         f"{t_.WeatherDelay_share:.0%} of delay minutes carry the Weather code, so the BTS weather share is a floor for weather's role.")

co = tbl("gold_corridor_monthly")
fig, ax1 = plt.subplots(figsize=(9, 4.5))
for reg, d in co.groupby("region"):
    d = d.sort_values("Month")
    ax1.plot(d.Month, d.dep_delay15_rate * 100, "o-", label=f"{reg}: % delayed")
    ax1.bar(d.Month + (-0.2 if "corridor" in reg else 0.2), d.thunder_day_share * 100, width=0.4, alpha=0.3,
            label=f"{reg}: % thunderstorm days")
ax1.set(title="Professor's July question: thunderstorms and delays, TX-Gulf-SE-Baltimore corridor vs other big airports",
        xlabel="Month", ylabel="%")
ax1.legend(fontsize=7)
savefig(fig, "uc2_corridor_july")
cj = co[(co.Month == 7)].set_index("region")
if len(cj) == 2:
    k = [r for r in cj.index if "corridor" in r][0]
    o_ = [r for r in cj.index if "corridor" not in r][0]
    note("UC2", f"July check: corridor airports had thunderstorms on {cj.loc[k, 'thunder_day_share']:.0%} of days and "
         f"{cj.loc[k, 'dep_delay15_rate']:.0%} of departures late, versus {cj.loc[o_, 'thunder_day_share']:.0%} and "
         f"{cj.loc[o_, 'dep_delay15_rate']:.0%} at the other big airports.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### What ai_query added to UC2: why the worst days happened

# COMMAND ----------

ad = tbl("gold_ai_driver_by_month")
if len(ad):
    pv = ad.pivot_table(index="Month", columns="primary_driver", values="excess_delayed_flights", aggfunc="sum").fillna(0)
    fig, ax = plt.subplots(figsize=(10, 4.5))
    pv.plot(kind="bar", stacked=True, ax=ax, colormap="tab10")
    ax.set(title="80 worst airport-days, labelled by the LLM: excess delayed flights by driver", xlabel="Month",
           ylabel="excess delayed flights")
    ax.legend(fontsize=7, bbox_to_anchor=(1.01, 1), loc="upper left")
    savefig(fig, "uc2_ai_drivers")
    v = tbl("gold_ai_label_validation")
    top = ad.groupby("primary_driver").excess_delayed_flights.sum().sort_values(ascending=False)
    note("UC2", f"ai_query labelled {len(v)} disruption days; leading driver by excess delayed flights: {top.index[0]} "
         f"({top.iloc[0] / top.sum():.0%}). The LLM agreed with a rule-based check on {v.agree.mean():.0%} of days and claimed "
         f"weather with no weather observed on {int(v.weather_claim_without_weather.sum())} days.")
    ke = v[v.known_event.str.lower() != "none"]
    if len(ke):
        note("UC2", "Real-world events the LLM named (verify before quoting): " +
             "; ".join(f"{e} ({len(d)} airport-days)" for e, d in ke.groupby("known_event")) + ".")

# COMMAND ----------

# MAGIC %md
# MAGIC # UC1 part B: carriers, who absorbs cascades best (adjusted for size), and the Spirit case study

# COMMAND ----------

sc = tbl("gold_carrier_scorecard")
fig, ax = plt.subplots(figsize=(8, 5.5))
for r in sc.itertuples():
    ax.scatter(r.share_of_us_flights * 100, r.arr_delay15_rate * 100, s=60 + 600 * (r.cancel_rate or 0) * 10,
               color=GROUP_COLORS.get(r.carrier_group, "grey"), alpha=0.8)
    ax.annotate(r.Reporting_Airline, (r.share_of_us_flights * 100, r.arr_delay15_rate * 100), xytext=(4, 3),
                textcoords="offset points", fontsize=9)
ax.set_xscale("log")
ax.set(title="Carrier size vs late arrivals (bubble size = cancellation rate)", xlabel="% of U.S. flights (log scale)",
       ylabel="% of arrivals 15+ min late")
savefig(fig, "uc1_carrier_size_vs_delay")
sc_sorted = sc.sort_values("resilience_rank_avg")
print(sc_sorted[["Reporting_Airline", "carrier_name", "flights", "share_of_us_flights", "arr_delay15_rate", "cancel_rate",
                 "absorb_rate", "carryover_slope_raw", "early_arrival_share", "resilience_rank_avg"]].to_string(index=False))
note("UC1", f"Size-adjusted resilience ranking (average rank on late arrivals, cancellations, absorption and carry-over): best "
     + ", ".join(sc_sorted.Reporting_Airline.head(3)) + "; weakest " + ", ".join(sc_sorted.Reporting_Airline.tail(3)) + ".")
corr = sc[["share_of_us_flights", "arr_delay15_rate"]].corr(method="spearman").iloc[0, 1]
note("UC1", f"Size vs delays: Spearman correlation between a carrier's share of U.S. flights and its late-arrival rate is {corr:.2f}.")

ap = tbl("gold_airport_carrier_top15")
hm = ap.pivot_table(index="Origin", columns="Reporting_Airline", values="dep_delay15_rate")
hm = hm.loc[ap.groupby("Origin").airport_dep_delay15_rate.first().sort_values(ascending=False).index]
fig, ax = plt.subplots(figsize=(11, 6))
im = ax.imshow(hm.values * 100, cmap="viridis", aspect="auto")
ax.set_xticks(range(len(hm.columns)), hm.columns)
ax.set_yticks(range(len(hm.index)), hm.index)
fig.colorbar(im, label="% departures 15+ min late")
ax.set(title="Top 15 delay airports, broken out by carrier (blank = under 300 flights)")
savefig(fig, "uc1_top15_airports_by_carrier")
spread = ap.groupby("Origin").dep_delay15_rate.agg(["min", "max"])
w = (spread["max"] - spread["min"]).idxmax()
note("UC1", f"Same airport, different carriers: at {w}, the best carrier has {spread.loc[w, 'min']:.0%} of departures late "
     f"and the worst {spread.loc[w, 'max']:.0%} (largest gap among the top 15).")

cm = tbl("gold_carrier_monthly")
fig, ax = plt.subplots(1, 2, figsize=(12, 4))
for car, d in cm.groupby("Reporting_Airline"):
    d = d.sort_values("Month")
    hl = car == "NK"
    for i, col_ in enumerate(["flights", "arr_delay15_rate"]):
        ax[i].plot(d.Month, d[col_] / (d[col_].iloc[0] if col_ == "flights" else 0.01), color="#e07a5f" if hl else "#cccccc",
                   lw=2.5 if hl else 1, label="Spirit (NK)" if hl and i == 0 else None, zorder=3 if hl else 1)
ax[0].set(title="Monthly flights relative to January", xlabel="Month", ylabel="index (Jan = 1)")
ax[1].set(title="% arrivals 15+ min late", xlabel="Month", ylabel="%")
ax[0].legend()
savefig(fig, "uc1_spirit_case_study")
nk = cm[cm.Reporting_Airline == "NK"].set_index("Month").sort_index()
if len(nk):
    chg = (cm[cm.Month == 12].set_index("Reporting_Airline").flights / cm[cm.Month == 1].set_index("Reporting_Airline").flights - 1)
    nk_rank = int((chg.sort_values().index == "NK").argmax()) + 1
    note("UC1", f"Spirit (filed Chapter 11 on Nov 18, 2024): monthly flights went from {nk.flights.iloc[0]:,.0f} in January to "
         f"{nk.flights.iloc[-1]:,.0f} in December ({chg.get('NK', float('nan')):+.0%}); median change for the other carriers "
         f"{chg.drop('NK', errors='ignore').median():+.0%}; Spirit ranks {nk_rank} of {len(chg)} (1 = biggest cut). Its late-arrival "
         f"rank in the scorecard: {int(sc.set_index('Reporting_Airline').rank_arr_delay15_rate.get('NK', -1))} of {len(sc)}.")
cr = tbl("gold_ai_carrier_review")
if len(cr):
    nkr = cr[cr.Reporting_Airline == "NK"]
    note("UC1", f"Blind ai_query review rated {int((cr.stress_level == 'high').sum())} carriers as high stress; Spirit (shown as "
         f"{nkr.blind_id.iloc[0] if len(nkr) else '?'}) was rated '{nkr.stress_level.iloc[0] if len(nkr) else '?'}'. One bankruptcy is "
         f"a case study, not a validated predictor.")

pad = sc.sort_values("early_arrival_share")
note("UC1", f"Early arrivals as schedule padding: {pad.iloc[-1].Reporting_Airline} lands early on {pad.iloc[-1].early_arrival_share:.0%} of "
     f"flights and {pad.iloc[0].Reporting_Airline} on {pad.iloc[0].early_arrival_share:.0%}. Padding buys on-time statistics and absorbs "
     "delays, but every padded minute is paid-for crew and aircraft time; we can measure the minutes, not the dollars.")

# COMMAND ----------

kf = spark.createDataFrame([(u, i + 1, t) for i, (u, t) in enumerate(findings)], "use_case string, n int, finding string")
save(kf, "gold_key_findings")
show(spark.table(T("gold_key_findings")).orderBy("n"), 50)
print("figures saved to", FIG_DIR)
