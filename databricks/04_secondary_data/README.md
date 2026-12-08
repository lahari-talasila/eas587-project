# 04 Secondary data: NOAA airport weather

## What we did
We added daily weather observations for 37 large U.S. airports (NOAA GHCN-Daily, the official ASOS
station at each airport) for all of 2024, joined them to every flight at both its origin and its
destination, and measured what weather adds.

## Why this source
In Phase 2 the professor asked whether the July spike was "weather in the Southeast, the Texas coast
through Baltimore", and pointed at the five BTS delay causes ("see weather"). BTS only tells us how many
minutes an airline *labelled* as weather. Independent observations let us:
1. test the July corridor theory directly,
2. check whether weather hides inside other cause codes (NAS, late aircraft),
3. give the delay model information it did not have before (feature set B in stage 05).

We also considered the T-100 route data planned in Phase 1. It describes seats and capacity per month,
which cannot explain day-to-day spikes, so weather was the better fit for the questions we were asked.

## How it works
1. `ref_airport_station` maps each airport to its station ID and a keyword expected in the station name.
   19 of the 37 airports form the professor's corridor (Texas, Gulf, Southeast, up to BWI and PHL).
2. **Bronze:** reads the station CSVs as strings, keeps Dec 2023 to Dec 2024.
3. **Silver:** converts units (PRCP is tenths of mm, TMAX/TMIN tenths of degrees C, wind tenths of m/s;
   the notebook checks the scale from the data), and turns the `WTxx` weather-type codes into flags:
   thunder, fog, ice or hail, snow, high wind. Derived flags: `heavy_rain` (25+ mm), `strong_gust`
   (17+ m/s), `freezing`, a 0-6 `weather_severity` score and `severe_weather_day` (score 2+).
   A name check prints each station's name next to its airport so a wrong ID is caught by eye.
4. **Gold:** `gold_flights_weather` joins weather on airport + date twice (`o_*` origin, `d_*` destination);
   `gold_airport_daily_weather` joins it to the airport-day table.
5. **Evidence tables:** `gold_weather_effect` (delay rate with and without each condition),
   `gold_weather_cause_check` (BTS cause shares on thunderstorm days vs normal days) and
   `gold_corridor_monthly` (thunderstorm days and delay rate per month, corridor vs others).

## What we tried, what worked, what did not
- **Downloading inside Databricks.** The notebook tries NOAA directly, but Free Edition blocks most outside
  sites, so `download_weather.sh` downloads on a laptop and trims each file (the full files hold decades
  of history) before upload.
- **Reading all station files in one `spark.read` (failed on real data).** Our first real run showed 0 thunderstorm
  days at every corridor airport, all year. The cause: stations report different columns in a different order,
  and a single CSV read over a folder lines files up by *position* using the first file's header, so values
  landed in the wrong columns without any error. Our small test data had identical columns in every file, so it
  never showed up there. We now read each station file on its own and stack them with `unionByName`, which
  matches columns by name. A per-airport check (thunder days, average high, wettest day) confirms the values.
- **Joining on station name (rejected).** Names differ from city names ("DAL FTW WSCMO AIRPORT"), so we
  join on station ID and use the name only as a check.
- **First test run of the join failed** with an "ambiguous reference" error: Spark column names are not
  case sensitive, so `STATION` in the weather file clashed with `station` in our lookup table. We renamed
  ours to `station_id`.
- **Observed weather as a model feature.** It is a stand-in for a perfect day-ahead forecast, so model B's
  score is an upper bound. We say this in every place the result appears.

## Inputs
37 station CSVs in the `weather` folder of the volume, plus `gold_flights` and `gold_airport_daily`.

## Outputs
`ref_airport_station`, `bronze_weather`, `silver_weather_daily`, `gold_flights_weather`,
`gold_airport_daily_weather`, `gold_weather_effect`, `gold_weather_cause_check`, `gold_corridor_monthly`.

## How to reproduce
1. `bash download_weather.sh` on a laptop (needs `curl`, about 1 minute).
2. Upload `./weather/*.csv` to `/Volumes/workspace/eas587/raw/weather/`.
3. Run `04_secondary_weather` after 03.

## Results from our run
- **July corridor (the professor's question):** corridor airports had thunderstorms on **41%** of airport-days
  in July and **36%** of departures left 15+ minutes late, the worst month of the year in either region. The
  other big airports had thunderstorms on 17% of July days and 28% late departures. Across the year the
  corridor's delay rate rises and falls with its thunderstorm share (May 29% / 31%, July 41% / 36%,
  August 31% / 26%). January's spike (26% late, 8% thunder days) has a different cause: winter and holidays.
- **Weather lift:** on heavy-rain days 38% of departures were 15+ minutes late, 1.7 times the overall rate.
- **Cause codes:** on thunderstorm days only 12% of delay minutes are coded as Weather (3% on normal days);
  late aircraft (42%), carrier (27%) and NAS (19%) carry the rest. So the BTS weather share is a floor for
  weather's real role, which is why observed weather adds information.
