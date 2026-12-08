# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Secondary data: NOAA GHCN-Daily airport weather (2024)
# MAGIC
# MAGIC **Why weather?** In Phase 2 the professor asked whether the July spike was "weather in the
# MAGIC Southeast, the Texas coast through Baltimore", and pointed at the 5 BTS delay causes ("see
# MAGIC weather"). BTS only tells us how many minutes an airline *labelled* as weather. Independent
# MAGIC weather observations let us (1) test the July theory, (2) check whether weather hides inside other
# MAGIC cause codes, and (3) give the delay model information it did not have before.
# MAGIC
# MAGIC **Source:** NOAA NCEI Global Historical Climatology Network, Daily (GHCN-Daily), one CSV per
# MAGIC airport weather station (the ASOS station at the airport). U.S. public domain.
# MAGIC `https://www.ncei.noaa.gov/data/global-historical-climatology-network-daily/access/<STATION>.csv`
# MAGIC
# MAGIC **Inputs:** station CSVs in `/Volumes/<catalog>/<schema>/raw/weather/`, plus `gold_flights` and
# MAGIC `gold_airport_daily` from 03.
# MAGIC
# MAGIC **Outputs:** `bronze_weather`, `silver_weather_daily`, `gold_flights_weather`,
# MAGIC `gold_airport_daily_weather`, `gold_weather_effect`, `gold_weather_cause_check`,
# MAGIC `gold_corridor_monthly`.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

from pyspark.sql import functions as F

# Airport -> GHCN-Daily station at that airport, and a word that must appear in the station NAME.
# 37 airports: the busiest U.S. airports plus the Gulf/Southeast/Mid-Atlantic corridor the professor
# asked about. Together they handle roughly two thirds of 2024 departures.
AIRPORT_STATIONS = {
    "ATL": ("USW00013874", "ATLANTA"), "DFW": ("USW00003927", "DAL|FT WORTH|FORT WORTH"), "DEN": ("USW00003017", "DENVER"),
    "ORD": ("USW00094846", "CHICAGO"), "CLT": ("USW00013881", "CHARLOTTE"), "LAX": ("USW00023174", "LOS ANGELES"),
    "LAS": ("USW00023169", "LAS VEGAS"), "PHX": ("USW00023183", "PHOENIX"), "MCO": ("USW00012815", "ORLANDO"),
    "SEA": ("USW00024233", "SEATTLE"), "IAH": ("USW00012960", "HOUSTON"), "LGA": ("USW00014732", "LAGUARDIA"),
    "DTW": ("USW00094847", "DETROIT"), "MSP": ("USW00014922", "MINNEAPOLIS"), "EWR": ("USW00014734", "NEWARK"),
    "SFO": ("USW00023234", "SAN FRANCISCO"), "BOS": ("USW00014739", "BOSTON"), "JFK": ("USW00094789", "JFK|KENNEDY"),
    "SLC": ("USW00024127", "SALT LAKE"), "MIA": ("USW00012839", "MIAMI"), "FLL": ("USW00012849", "LAUDERDALE"),
    "BWI": ("USW00093721", "BALTIMORE"), "SAN": ("USW00023188", "SAN DIEGO"), "DCA": ("USW00013743", "WASHINGTON"),
    "PHL": ("USW00013739", "PHILADELPHIA"), "TPA": ("USW00012842", "TAMPA"), "BNA": ("USW00013897", "NASHVILLE"),
    "AUS": ("USW00013904", "AUSTIN"), "MDW": ("USW00014819", "MIDWAY"), "IAD": ("USW00093738", "DULLES"),
    "HOU": ("USW00012918", "HOUSTON|HOBBY"), "DAL": ("USW00013960", "DALLAS|LOVE"), "PDX": ("USW00024229", "PORTLAND"),
    "STL": ("USW00013994", "LOUIS"), "MSY": ("USW00012916", "NEW ORLEANS"), "SAT": ("USW00012921", "SAN ANTONIO"),
    "RDU": ("USW00013722", "RALEIGH"),
}
# The professor's "Texas coast through Baltimore" corridor.
CORRIDOR = ["IAH", "HOU", "AUS", "SAT", "DFW", "DAL", "MSY", "ATL", "BNA", "CLT", "RDU", "MCO", "TPA",
            "MIA", "FLL", "DCA", "IAD", "BWI", "PHL"]

stations = spark.createDataFrame(
    [(a, s, k, a in CORRIDOR) for a, (s, k) in AIRPORT_STATIONS.items()],
    "airport string, station_id string, name_keyword string, in_corridor boolean")
save(stations, "ref_airport_station")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get the files
# MAGIC Free Edition serverless only reaches a short list of trusted sites, so the reliable route is to
# MAGIC download the station CSVs on your laptop (`download_weather.sh` in this folder) and upload them
# MAGIC to the `weather/` folder of the volume. If a file is missing, the cell below tries to fetch it
# MAGIC directly from NOAA and tells you which ones it could not get.

# COMMAND ----------

def have(path):
    try:
        if IS_DATABRICKS:
            dbutils.fs.ls(path)
            return True
        return os.path.exists(path)
    except Exception:
        return False


missing = [s for s, _ in AIRPORT_STATIONS.values() if not have(f"{WEATHER_DIR}/{s}.csv")]
if missing and IS_DATABRICKS:
    import urllib.request
    os.makedirs(WEATHER_DIR, exist_ok=True)
    base = "https://www.ncei.noaa.gov/data/global-historical-climatology-network-daily/access/"
    for s in list(missing):
        try:
            urllib.request.urlretrieve(base + f"{s}.csv", f"{WEATHER_DIR}/{s}.csv")
            missing.remove(s)
            print("downloaded", s)
        except Exception as e:
            print("could not download", s, "->", type(e).__name__)
print(f"stations available: {len(AIRPORT_STATIONS) - len(missing)} of {len(AIRPORT_STATIONS)}; missing: {missing}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: raw station files as strings (2023 rows included, filtered later)

# COMMAND ----------

# Each station reports a different set of columns (not every station has WT03, WSF2, ...), and in a
# different order. One spark.read over the whole folder would line the files up by POSITION using the
# first file's header, silently putting values in the wrong columns. So we read each file on its own
# and stack them by column NAME.
from functools import reduce
WANT = ["STATION", "DATE", "NAME", "PRCP", "SNOW", "SNWD", "TMAX", "TMIN", "AWND", "WSF2",
        "WT01", "WT02", "WT03", "WT04", "WT05", "WT06", "WT08", "WT09", "WT11", "WT16", "WT17", "WT18"]
parts = []
for s_id, _ in AIRPORT_STATIONS.values():
    if s_id in missing:
        continue
    d = (spark.read.option("header", True).option("inferSchema", False).csv(f"{WEATHER_DIR}/{s_id}.csv")
         .select("*", F.col("_metadata.file_name").alias("_source_file")))
    for col_ in WANT:  # stations do not all report the same elements; add missing ones as null
        if col_ not in d.columns:
            d = d.withColumn(col_, F.lit(None).cast("string"))
    parts.append(d.select(*WANT, "_source_file"))
wraw = reduce(lambda a, b: a.unionByName(b), parts).withColumn("_ingest_ts", F.current_timestamp())
bronze_w = wraw.filter(F.col("DATE").between("2023-12-01", "2024-12-31"))
save(bronze_w, "bronze_weather")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: typed, unit-converted, one row per airport per day
# MAGIC GHCN-Daily stores PRCP in tenths of mm, TMAX/TMIN in tenths of degrees C and AWND/WSF2 in tenths of
# MAGIC m/s (SNOW and SNWD are plain mm). The `WTxx` columns are weather-type flags (1 = observed):
# MAGIC WT01 fog, WT02 heavy fog, WT03 thunder, WT04 ice pellets, WT05 hail, WT06 glaze/rime,
# MAGIC WT08 smoke or haze, WT09 blowing snow, WT11 high winds, WT16 rain, WT17 freezing rain, WT18 snow.
# MAGIC As a guard, the scale is detected from the data: if the 95th percentile of TMAX is above 60 the
# MAGIC values must be tenths.

# COMMAND ----------

bw = spark.table(T("bronze_weather"))


def n(c):
    return F.expr(f"try_cast(nullif(trim(`{c}`), '') AS double)")


p95 = bw.select(F.percentile_approx(n("TMAX"), 0.95)).first()[0] or 0
scale = 10.0 if p95 > 60 else 1.0
print(f"TMAX p95 raw = {p95}; dividing tenths-based fields by {scale}")

flag = lambda c: F.coalesce(n(c), F.lit(0.0)) > 0  # noqa: E731
sw = (bw.join(F.broadcast(spark.table(T("ref_airport_station"))), bw.STATION == F.col("station_id"))
      .select(F.col("airport"), F.to_date("DATE").alias("FlightDate"), F.col("NAME").alias("station_name"),
              F.col("name_keyword"), F.col("in_corridor"),
              (n("PRCP") / scale).alias("prcp_mm"), n("SNOW").alias("snow_mm"), n("SNWD").alias("snow_depth_mm"),
              (n("TMAX") / scale).alias("tmax_c"), (n("TMIN") / scale).alias("tmin_c"),
              (n("AWND") / scale).alias("wind_avg_ms"), (n("WSF2") / scale).alias("wind_gust_ms"),
              flag("WT03").cast("int").alias("thunder"),
              (flag("WT01") | flag("WT02")).cast("int").alias("fog"),
              (flag("WT04") | flag("WT05") | flag("WT06") | flag("WT17")).cast("int").alias("ice_or_hail"),
              (flag("WT09") | flag("WT18")).cast("int").alias("snow_obs"),
              flag("WT11").cast("int").alias("high_wind_obs")))
sw = (sw.withColumn("heavy_rain", (F.coalesce("prcp_mm", F.lit(0.0)) >= 25).cast("int"))
        .withColumn("snow_day", ((F.coalesce("snow_mm", F.lit(0.0)) > 0) | (F.col("snow_obs") == 1)).cast("int"))
        .withColumn("strong_gust", (F.coalesce("wind_gust_ms", F.lit(0.0)) >= 17).cast("int"))
        .withColumn("freezing", (F.col("tmin_c") <= 0).cast("int"))
        .withColumn("weather_severity", F.col("thunder") + F.col("heavy_rain") + F.col("snow_day") +
                    F.col("ice_or_hail") + F.col("strong_gust") + F.col("fog"))
        .withColumn("severe_weather_day", (F.col("weather_severity") >= 2).cast("int")))
# The station-name check: catches a wrong station ID before it pollutes the model.
name_check = (sw.groupBy("airport", "station_name", "name_keyword").agg(F.count("*").alias("days"))
              .withColumn("name_ok", F.expr("upper(station_name) rlike name_keyword")
                          | F.upper("station_name").contains(F.col("airport"))))
show(name_check.orderBy("name_ok", "airport"), 50)
bad = [r.airport for r in name_check.filter("NOT name_ok").collect()]
if bad:
    # Not excluded automatically: NOAA names vary ("DAL FTW WSCMO AIRPORT"). Read the table above and,
    # if a station really is the wrong place, delete its CSV from the volume and re-run this notebook.
    print("CHECK BY EYE: station name has no expected keyword for", bad)
sw = sw.drop("name_keyword")
save(sw.filter(F.year("FlightDate") == 2024), "silver_weather_daily")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: join weather to every flight at both ends
# MAGIC Join key is airport + calendar date, done twice: once for the origin (`o_*`) and once for the
# MAGIC destination (`d_*`). Flights from airports outside the 37 get nulls and `has_origin_weather = 0`.
# MAGIC Important for the model: these are *observed* daily values, which stands in for a perfect
# MAGIC same-day forecast. We state this as a limitation instead of hiding it.

# COMMAND ----------

wd = spark.table(T("silver_weather_daily"))
WCOLS = ["prcp_mm", "snow_mm", "tmax_c", "tmin_c", "wind_avg_ms", "wind_gust_ms", "thunder", "fog",
         "heavy_rain", "snow_day", "ice_or_hail", "strong_gust", "freezing", "weather_severity", "severe_weather_day"]
o = wd.select(F.col("airport").alias("Origin"), "FlightDate", *[F.col(c).alias(f"o_{c}") for c in WCOLS])
d = wd.select(F.col("airport").alias("Dest"), "FlightDate", *[F.col(c).alias(f"d_{c}") for c in WCOLS])
gfw = (spark.table(T("gold_flights"))
       .join(F.broadcast(o), ["Origin", "FlightDate"], "left")
       .join(F.broadcast(d), ["Dest", "FlightDate"], "left")
       .withColumn("has_origin_weather", F.col("o_weather_severity").isNotNull().cast("int"))
       .withColumn("has_dest_weather", F.col("d_weather_severity").isNotNull().cast("int")))
save(gfw, "gold_flights_weather", partition_by="Month")

adw = spark.table(T("gold_airport_daily")).join(wd.withColumnRenamed("airport", "Origin"), ["Origin", "FlightDate"], "inner")
save(adw, "gold_airport_daily_weather")

cov = spark.table(T("gold_flights_weather")).agg(F.avg("has_origin_weather").alias("share_with_origin_weather"),
                                                 F.avg("has_dest_weather").alias("share_with_dest_weather"))
show(cov)

# COMMAND ----------

# MAGIC %md
# MAGIC ## What does weather add? Three checks
# MAGIC **(a) Delay lift by weather condition** at the origin airport.

# COMMAND ----------

fw = spark.table(T("gold_flights_weather")).filter("has_origin_weather = 1")
base_rate = fw.agg(F.avg("DepDel15")).first()[0]
effect = None
for cond in ["thunder", "heavy_rain", "snow_day", "ice_or_hail", "strong_gust", "fog", "freezing", "severe_weather_day"]:
    part = (fw.groupBy(F.col(f"o_{cond}").alias("flag"))
            .agg(F.count("*").alias("flights"), F.avg("DepDel15").alias("dep_delay15_rate"),
                 F.percentile_approx("DepDelay", 0.9).alias("p90_dep_delay"))
            .withColumn("condition", F.lit(cond)))
    effect = part if effect is None else effect.unionByName(part)
effect = effect.withColumn("lift_vs_all", F.col("dep_delay15_rate") / F.lit(base_rate)).orderBy("condition", "flag")
save(effect, "gold_weather_effect")
show(effect, 30)

# COMMAND ----------

# MAGIC %md
# MAGIC **(b) Does weather hide inside other BTS cause codes?** On thunderstorm days, compare the share of
# MAGIC delay minutes the airlines coded as Weather with the other four codes. If most storm-day delay minutes
# MAGIC still carry a non-weather code, the 5-cause breakdown under-counts weather's real role.

# COMMAND ----------

CAUSES = ["CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay"]
cause_check = (spark.table(T("gold_airport_daily_weather"))
               .withColumn("day_type", F.when(F.col("thunder") == 1, "thunderstorm day")
                           .when(F.col("severe_weather_day") == 1, "other severe weather")
                           .otherwise("normal day"))
               .groupBy("day_type")
               .agg(F.count("*").alias("airport_days"), F.avg("dep_delay15_rate").alias("avg_dep_delay15_rate"),
                    (F.sum("cancelled") / F.sum("flights")).alias("cancel_per_flight"),
                    *[F.sum(c).alias(c) for c in CAUSES]))
tot = sum(F.col(c) for c in CAUSES)
for c in CAUSES:
    cause_check = cause_check.withColumn(f"{c}_share", F.col(c) / tot)
cause_check = cause_check.withColumn("delay_min_per_flight_proxy", tot / F.col("airport_days"))
save(cause_check, "gold_weather_cause_check")
show(cause_check)

# COMMAND ----------

# MAGIC %md
# MAGIC **(c) The professor's July theory.** Monthly thunderstorm days and delay rate in the
# MAGIC Texas-to-Baltimore corridor versus all other weather-covered airports.

# COMMAND ----------

corr = (spark.table(T("gold_airport_daily_weather"))
        .withColumn("region", F.when(F.col("in_corridor"), "TX-Gulf-SE-Baltimore corridor").otherwise("other big airports"))
        .groupBy("region", "Month")
        .agg(F.sum("thunder").alias("thunder_airport_days"),
             F.avg("thunder").alias("thunder_day_share"),
             (F.sum(F.col("dep_delay15_rate") * F.col("flights")) / F.sum("flights")).alias("dep_delay15_rate"),
             F.sum("flights").alias("flights"))
        .orderBy("region", "Month"))
save(corr, "gold_corridor_monthly")
show(corr, 30)
