# 02 Silver clean

## What we did
We turned the raw strings into typed, validated, analysis-ready flights. This is a Spark port of our
Phase 2 pandas cleaning (`src/data_cleaning.py`) with the same rules, so the Phase 2 numbers can be
checked: 7,079,061 raw rows, 113,814 cancelled or diverted, 0 duplicates, 6,965,247 kept.

## Why this stage exists
Every later stage needs correct types (dates, minutes, flags), a clear rule for cancelled flights, and
delay-cause columns where a blank has a defined meaning. Doing it once here means Gold, the models and
the use cases all start from the same cleaned table.

## How it works
1. **Typing.** Numbers use `try_cast`, so a blank becomes null instead of failing (serverless runs with
   ANSI mode on, where a plain cast of `''` throws an error). `FlightDate` accepts both date formats BTS
   has used.
2. **Text cleanup.** Carrier, tail number and airport codes are trimmed and upper-cased. Placeholder tail
   numbers (`UNKNOWN`, `000000`, `0`, blank) become null because they identify no aircraft.
3. **Time helpers.** hhmm clock times become minutes after midnight (`crs_dep_min`, `crs_arr_min`, ...),
   so turn times can be computed by subtraction. `dep_hour` and `arr_hour` come from these.
4. **Cancelled and diverted flights** go to `silver_cancelled_diverted`. Their delays are null by
   design, and inventing them would be wrong. They are kept because they still used schedule slots.
5. **De-duplication** on date, carrier, flight number, origin, destination, scheduled time and tail.
6. **Delay causes.** BTS fills the 5 cause columns only for flights 15+ minutes late, so a blank means
   "does not apply" and becomes 0. `cause_unreported` flags late flights whose causes are all blank.
7. **Engineered columns** from Phase 2 (`is_weekend`, `season`, `route`, `distance_bin`, signed-log
   delays) plus two new ones for the professor's early-arrival question: `early_arrival` and
   `minutes_early`.
8. **Tukey fences per month** with `percentile_approx`. Outliers are flagged in `arr_outlier_iqr` and
   kept, because extreme delays are the cascades we study.
9. **Checks.** `silver_cleaning_stats` (counts per month) and `silver_validation` (six rules that should
   all be 0).

## What we tried, what worked, what did not
- **Plain `cast()` (failed).** With ANSI mode on, the first blank value stopped the job. `try_cast` fixed it.
- **One date format (failed in testing).** Some BTS downloads write `1/5/2024 12:00:00 AM`; we accept both.
- **Imputing cancelled flights' delays (rejected in Phase 2, still rejected).** No real value exists.
- **Dropping outliers (rejected).** It would delete the very cascades we want to explain.
- **pandas chunking from Phase 2 (replaced).** Phase 2 needed 200,000-row chunks to fit in laptop memory;
  Spark partitions the work, so the same rules run on all 12 months in one pass.

## Inputs
`bronze_ontime` from stage 01.

## Outputs
| Table | Grain |
|---|---|
| `silver_flights` | one completed flight (partitioned by `Month`) |
| `silver_cancelled_diverted` | one cancelled or diverted flight |
| `silver_cleaning_stats` | one month: rows in, rows kept, set aside, outliers, fences |
| `silver_validation` | one month: six validation rule counts |

## How to reproduce
Run `02_silver_clean` after 01. The last cells print the totals next to the Phase 2 totals.

## Results from our run
Silver reproduced Phase 2 exactly: **7,079,061 raw rows -> 6,965,247 completed flights**, with **113,814**
cancelled or diverted flights set aside, **0** duplicates and **0** rows without a delay. Five of the six
validation rules returned 0 in every month. The sixth, delays over 48 hours, found **16 flights** (0.0002%).
Those are real, consistent records of planes stuck for two days or more, so we kept them and they are
flagged as outliers like every other extreme delay.
