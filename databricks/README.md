# Phase 3: Databricks implementation

**Project:** Predicting and Explaining Flight-Delay Cascades Across the U.S. Air Network
**Team:** Lahari Talasila, Karthika Sundararajan (EAS 587, Fall 2026)

In Phase 2 we cleaned and explored 2024 BTS On-Time data with pandas on a laptop. For Phase 3 we
rebuilt the whole project in Databricks as a Bronze, Silver and Gold (medallion) pipeline in Spark,
added NOAA airport weather as a secondary source, trained Spark ML models, and used `ai_query()` to
label and explain the worst delay days. This folder documents every stage; the Databricks workspace
holds the running system.

## Our two use cases

| | Question | Who benefits |
|---|---|---|
| **UC1 Delay cascades, and who stops them** | When a plane arrives late, how much delay reaches its next flight, does it grow through the day, what absorbs it, and which carriers handle cascades best once size is accounted for (including the Spirit bankruptcy case study)? | airline schedule planners, airport operations, passengers choosing airlines and connections, analysts watching airline health |
| **UC2 Predicting 15+ minute delays, and explaining the worst days** | How well and how early can we predict a delayed departure, what does weather add, and what drove the worst disruption days? | airline operations control, airports staffing for bad days, travellers and travel apps |

Both use the BTS On-Time 2024 data (primary, 7.08 M flights) and NOAA airport weather (secondary).
Full findings: `07_use_cases/README.md`. A live `ai_query()` demo for one disruption day is in
`06_ai_query/demo_ai_query.sql`.

## What is in each folder

| # | Folder | Notebook | What it produces |
|---|---|---|---|
| | `_common.py` | shared settings (`%run` by every notebook) | catalog, schema, volume paths, `save()` helper |
| 1 | `01_bronze_ingest/` | `01_bronze_ingest.py` | `bronze_ontime`, `bronze_ingest_log` |
| 2 | `02_silver_clean/` | `02_silver_clean.py` | `silver_flights`, `silver_cancelled_diverted`, `silver_cleaning_stats`, `silver_validation` |
| 3 | `03_gold_build/` | `03_gold_build.py` | `gold_flights`, `gold_rotation_pairs`, carrier, airport, route and chain tables |
| 4 | `04_secondary_data/` | `04_secondary_weather.py`, `download_weather.sh` | `bronze_weather`, `silver_weather_daily`, `gold_flights_weather`, weather evidence tables |
| 5 | `05_modeling/` | `05_modeling.py` | `gold_model_results`, `gold_feature_importance`, `gold_model_predictions`, `gold_absorption_*` |
| 6 | `06_ai_query/` | `06_ai_query.py`, `demo_ai_query.sql` | `gold_ai_disruption_labels`, `gold_ai_label_validation`, `gold_ai_carrier_review`, ... |
| 7 | `07_use_cases/` | `07_use_cases.py` | `gold_key_findings`, all figures as PNG |
| 8 | `08_dashboard_results_story/` | `08_results_story.py`, `dashboard_queries.sql` | story notebook and AI/BI dashboard |
| | `run_all.py` | runs 01 to 08 in order | |

## How to reproduce (about 1 hour, most of it waiting)

**Environment.** Databricks Free Edition (serverless compute, Unity Catalog). Serverless environment
version 4 or newer is needed for Spark ML (`pyspark.ml`); set it in the notebook's Environment panel
if your default is older. Everything uses the `workspace` catalog and an `eas587` schema; both can be
changed with the `catalog` and `schema` widgets at the top of any notebook.

1. **Import the notebooks.** Workspace > your folder > Import > select the files from this `databricks/`
   folder (or create a Git folder linked to this repository). Keep the folder structure, because each
   notebook calls `%run ../_common`.
2. **Create the schema and volume.** Open `_common` and run it once. It creates `workspace.eas587` and the
   volume `workspace.eas587.raw`.
3. **Upload the primary data.** Download the 12 monthly 2024 files with `src/data_access.py` (Phase 2) or
   from the BTS TranStats page (Table 236, "Prezipped File"). Unzip them. In Catalog Explorer open
   `workspace > eas587 > raw`, create a folder `bts`, and upload the 12 CSVs into it.
4. **Upload the secondary data.** On a laptop run `bash 04_secondary_data/download_weather.sh`, which saves
   37 trimmed station files to `./weather`. Create a folder `weather` in the volume and upload them.
5. **Run the notebooks in order** 01 to 08, or run `run_all.py`. Each stage only reads tables written by
   the stages before it, so any stage can be re-run on its own once its inputs exist.

| Stage | Needs | Typical run time on Free Edition |
|---|---|---|
| 01 Bronze | CSVs in `raw/bts` | 3-5 min |
| 02 Silver | 01 | 3-5 min |
| 03 Gold | 02 | 5-10 min |
| 04 Weather | 03 and files in `raw/weather` | 2-4 min |
| 05 Modeling | 03, 04 | 15-30 min (`sample_frac` widget controls it) |
| 06 ai_query | 03, 04, 05 | 5-10 min |
| 07 Use cases | 03 to 06 | 2-3 min |
| 08 Story | 07 | 1 min |

## How the professor's Phase 2 feedback is answered

| Feedback | Where |
|---|---|
| "Do the .93 by carrier, big ones vs small ones" | 03 section 4, `gold_carryover_by_carrier`; 07 UC1 |
| "30 min late, carry over, does it grow?" | 03 section 5, `gold_chain_growth`; 07 UC1 |
| "Are there carriers who are better at handling delays?" / "measure carrier to volume" | 03 section 8, `gold_carrier_scorecard`; 07 UC1 |
| "Expand top 15 airports by carrier" | 03 section 9, `gold_airport_carrier_top15`; 07 UC1 |
| "Heat map as filtered: January, 10% delays" | 08, filtered heat maps (January, and worst 10% of delays) |
| "Do the tail numbers follow the same route?" | 03 section 7, `gold_tail_routes`; 07 UC1 |
| "It includes whether a flight is early" / "make money off early arrivals" | 02 `early_arrival`, 03 `prev_early`, scorecard; 07 UC1 |
| "Delay cause, 5 types, see weather" / "July, weather in the Southeast, Texas coast through Baltimore" | 04 (weather source, cause check, corridor table); 06 ai_query |
| "Wonder about the connection cities" | 03 section 6, `gold_connection_cities`; 07 UC1 |
| "Could you use it to predict the next bankruptcy?" | 06 step 6 blind carrier review; 07 UC1 Spirit case study |

## Data lineage

```
BTS CSVs (12) -> bronze_ontime -> silver_flights ----------> gold_flights -> gold_rotation_pairs -> UC1 tables
                                  silver_cancelled_diverted /             \-> carrier / airport tables -> UC1
NOAA CSVs (37) -> bronze_weather -> silver_weather_daily -> gold_flights_weather -> 05 models -> UC2
                                                          \-> gold_airport_daily_weather -> 06 ai_query
all gold, model and ai tables -> 07 use cases -> gold_key_findings + figures -> 08 story and dashboard
```
