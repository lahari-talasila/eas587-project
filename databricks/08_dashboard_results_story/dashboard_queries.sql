-- AI/BI dashboard datasets for "Flight-Delay Cascades 2024"
-- In Databricks: Dashboards > Create dashboard > Data tab > "Create from SQL", paste ONE query per dataset,
-- name the dataset with the name in the comment, then add the visual listed next to it on the Canvas tab.
-- If you changed the catalog or schema widgets, replace workspace.eas587 below.

-- dataset: kpis  -> visual: Counter tiles (one per column)
SELECT
  (SELECT count(*) FROM workspace.eas587.silver_flights)                         AS completed_flights,
  (SELECT round(avg(DepDel15) * 100, 1) FROM workspace.eas587.silver_flights)    AS pct_departures_15_late,
  (SELECT round(carryover_slope_raw, 2) FROM workspace.eas587.gold_carryover_by_carrier WHERE Reporting_Airline = 'ALL') AS carryover_slope,
  (SELECT round(max(pr_auc), 3) FROM workspace.eas587.gold_model_results)        AS best_model_pr_auc;

-- dataset: carryover_by_carrier  -> visual: Bar (x = Reporting_Airline, y = carryover_slope_raw, color = carrier_group)
SELECT Reporting_Airline, carrier_name, carrier_group, carryover_slope_raw, absorb_rate, flights
FROM workspace.eas587.gold_carryover_by_carrier
WHERE Reporting_Airline <> 'ALL';

-- dataset: chain_growth  -> visual: Line (x = leg_of_day, y = median_dep_delay, color = first_leg_bucket)
SELECT first_leg_bucket, leg_of_day, median_dep_delay, flights
FROM workspace.eas587.gold_chain_growth
WHERE flights >= 200;

-- dataset: daily_delay  -> visual: Line (x = FlightDate, y = pct_late), then add a filter on Origin
SELECT Origin, FlightDate, flights, round(dep_delay15_rate * 100, 1) AS pct_late, cancelled
FROM workspace.eas587.gold_airport_daily;

-- dataset: weather_effect  -> visual: Bar (x = condition, y = pct_late, color = flag)
SELECT condition, CASE WHEN flag = 1 THEN 'yes' ELSE 'no' END AS flag, round(dep_delay15_rate * 100, 1) AS pct_late, flights
FROM workspace.eas587.gold_weather_effect;

-- dataset: model_results  -> visual: Table, or Bar (x = model + feature_set, y = pr_auc)
SELECT model, feature_set, round(roc_auc, 3) AS roc_auc, round(pr_auc, 3) AS pr_auc,
       round(precision, 3) AS precision, round(recall, 3) AS recall, round(f1, 3) AS f1
FROM workspace.eas587.gold_model_results
ORDER BY pr_auc DESC;

-- dataset: ai_disruptions  -> visual: Table (and a Bar of count by primary_driver)
SELECT Origin, FlightDate, round(dep_delay15_rate * 100, 0) AS pct_late, primary_driver, confidence,
       known_event, explanation
FROM workspace.eas587.gold_ai_disruption_labels
ORDER BY excess_delayed DESC;

-- dataset: carrier_scorecard  -> visual: Scatter (x = share_of_us_flights, y = arr_delay15_rate, label = Reporting_Airline)
SELECT Reporting_Airline, carrier_name, carrier_group, share_of_us_flights, arr_delay15_rate, cancel_rate,
       absorb_rate, early_arrival_share, resilience_rank_avg
FROM workspace.eas587.gold_carrier_scorecard;

-- dataset: top15_by_carrier  -> visual: Heatmap (x = Reporting_Airline, y = Origin, color = pct_late)
SELECT Origin, Reporting_Airline, round(dep_delay15_rate * 100, 1) AS pct_late, flights
FROM workspace.eas587.gold_airport_carrier_top15;

-- dataset: spirit_monthly  -> visual: Line (x = Month, y = flights, color = Reporting_Airline), then filter to NK and a few others
SELECT Reporting_Airline, Month, flights, round(arr_delay15_rate * 100, 1) AS pct_late, round(cancel_rate * 100, 2) AS pct_cancelled
FROM workspace.eas587.gold_carrier_monthly;
