# 08 Dashboard, results and story

## What is here
1. **`08_results_story.py`**, the story notebook: pipeline numbers, the key findings table, every figure
   from 07 grouped by use case, the model results, the top LLM-labelled disruption days, the carrier
   scorecard, the professor's filtered heat maps, and our limitations. It only reads finished tables, so
   it runs in about a minute and is what we open during the presentation.
2. **`dashboard_queries.sql`**: the datasets for a Databricks AI/BI dashboard.

## The professor's filtered heat map
In Phase 2 he asked for "the heat map as filtered, January, 10% delays". The story notebook draws two
versions of our weekday-by-hour heat map: January only (widget `heatmap_month`, so any month works), and
all of 2024 counting only the worst 10% of delays (departures at or above the 90th percentile of delay).

## How to build the dashboard (about 10 minutes, done in the UI)
1. **Dashboards > Create dashboard.** Name it "Flight-Delay Cascades 2024".
2. **Data tab > Create from SQL.** For each block in `dashboard_queries.sql`, paste the query and name
   the dataset as in its comment (`kpis`, `carryover_by_carrier`, ...).
3. **Canvas tab.** Add one visual per dataset, using the visual type written in each comment, for example
   a bar chart of `carryover_slope_raw` by `Reporting_Airline` colored by `carrier_group`.
4. Add a global filter on `Origin` for the `daily_delay` dataset.
5. **Publish**, then share it with the instructor and TA together with the workspace.

## What we tried
- Streamlit in Databricks Apps was an option in the handout. We chose an AI/BI dashboard plus a story
  notebook because both read the Gold tables directly, need no app code to maintain, and are easy for the
  graders to open.

## Inputs, outputs, reproduce
Reads `gold_key_findings`, model, ai_query, carrier and figure files from 05 to 07. Writes
`story_heatmaps_filtered.png`. Run after 07.
