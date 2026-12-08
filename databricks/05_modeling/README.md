# 05 Modeling

## What we did
Two Spark ML tasks, one per research question.

**Task A (Use Case 2), classification: will this departure be 15+ minutes late?** We trained the same
target on three feature sets that match three moments in time, so the result says not only *how well*
we can predict but *how early*:

| Feature set | Contents | Known |
|---|---|---|
| A schedule | carrier, origin, destination, month, weekday, hour, distance, congestion counts, leg of day, planned turn buffer | when the schedule is published |
| B schedule + weather | A + origin and destination weather from stage 04 | day before (forecast) |
| C + inbound | B + previous leg's arrival and departure delay | at the gate |

**Task B (Use Case 1), regression: how much of an inbound delay is passed on?** On aircraft turns whose
inbound leg was 15 to 300 minutes late, we predict the next departure delay. Linear regression gives
readable coefficients (minutes passed on per inbound minute, minutes saved per extra minute of planned
turn); GBT checks whether a non-linear model does better.

## Design decisions
- **Time-based split.** Train January to August, tune on September, test October to December. A random
  split would put flights from the same storm day in both train and test and inflate the scores.
- **Class imbalance.** About 1 in 5 departures is 15+ late. Logistic regression uses class weights; all
  models get a probability cut-off chosen on September to maximize F1.
- **Metrics.** ROC AUC and PR AUC (PR AUC is the honest one for a rare positive class), plus precision,
  recall and F1 at the chosen cut-off. Accuracy alone would reward "never late".
- **Baselines.** "Always on time" and a weekday-by-hour lookup (the Phase 2 heat map turned into a
  predictor). A model has to beat these to count.
- **Rows.** Flights from the 37 airports with weather, sampled with the `sample_frac` widget (default
  0.15) to fit Free Edition limits. Missing previous-leg delay means "first flight of the day", so it is
  filled with 0 plus a `has_prev_leg` flag instead of being dropped.
- **Categoricals.** One-hot for logistic regression; string indexes for trees with `maxBins=400`
  (about 350 airports).
- **Tracking.** Every run is logged to MLflow (parameters and metrics) and to `gold_model_results`.

## What we tried
| Round | Models | Purpose |
|---|---|---|
| 0 | always on time, weekday-hour lookup | baselines |
| 1 | logistic regression on A, B, C | what each feature block adds |
| 2 | random forest on B, GBT on B and C | do non-linear models help? |
| 3 | GBT depth 3 / 60 trees and depth 7 / 40 trees, picked on September | small tuning step |
| B | full pass-through, Phase 2 rule (0.93 x inbound + 4), linear regression, GBT regressor | cascade absorption |

## What worked and what did not
Task A, test months October to December (186,431 flights at `sample_frac` 0.15; 17.3% delayed):

| Model | Feature set | ROC AUC | PR AUC | Precision | Recall | F1 |
|---|---|---|---|---|---|---|
| always on time | none | 0.500 | 0.173 | | | |
| weekday-hour lookup | weekday + hour | 0.621 | 0.237 | | | |
| logistic regression | A schedule | 0.640 | 0.261 | 0.24 | 0.61 | 0.34 |
| logistic regression | B + weather | 0.653 | 0.288 | 0.25 | 0.61 | 0.35 |
| random forest | B + weather | 0.688 | 0.374 | 0.34 | 0.39 | 0.36 |
| GBT depth 5 | B + weather | 0.705 | **0.402** | 0.37 | 0.40 | 0.39 |
| logistic regression | C + inbound | 0.768 | 0.514 | 0.57 | 0.44 | 0.50 |
| GBT depth 5 | C + inbound | 0.837 | 0.706 | 0.77 | 0.53 | 0.63 |
| GBT depth 7 (tuned) | C + inbound | **0.839** | **0.709** | 0.78 | 0.53 | 0.63 |

- **What worked:** weather lifts the advance-notice GBT from about 0.26 to 0.40 PR AUC, and knowing the
  inbound delay nearly doubles it again to 0.71. Trees beat logistic regression at every stage.
- **What did not add much:** tuning. Depth 7 beat depth 5 by 0.003 PR AUC for 60% more training time.
- **Calibration:** risk deciles rise steadily (6% actually late in the lowest group, 86 to 93% in the top
  groups), but the middle groups over-predict (35% predicted vs 23% actual) because January to August had
  more delays than the October to December test months.
- **Feature importance (model B):** destination, planned turn time and origin lead; weather features
  together carry 21% of the importance.

Task B, turns with an inbound delay of 15 to 300 minutes:

| Model | RMSE | MAE | R2 |
|---|---|---|---|
| full pass-through | 55.6 | 24.1 | 0.22 |
| Phase 2 rule (0.93 x inbound + 4) | 55.0 | 24.3 | 0.24 |
| linear regression | **51.3** | 21.5 | **0.34** |
| GBT regressor | 52.6 | **17.8** | 0.31 |

Linear regression coefficients: each inbound minute passes on **0.84** minutes; each extra planned turn
minute removes **0.19** minutes (15 extra minutes save about 3); a thunderstorm at the turn airport adds
**7.5** minutes; each later leg of the day passes on 1.6 minutes less. An R2 of 0.34 says much of a turn's
delay comes from things outside our data (crew, gates, maintenance).

Things we learned while building:
- Trees refused to train with the default `maxBins=32` because airports have ~350 values.
- On serverless one Spark ML model must stay under 100 MB, so forests are kept to 40 trees of depth 10.

## Inputs
`gold_flights_weather`, `gold_rotation_pairs`, `silver_weather_daily`.

## Outputs
`gold_model_results`, `gold_feature_importance`, `gold_model_predictions` (test-set probabilities of the
best B model, used by 06 and the dashboard), `gold_model_calibration`, `gold_absorption_results`,
`gold_absorption_coefficients`, plus MLflow runs in the notebook's experiment.

## How to reproduce
Run `05_modeling` after 04. Use serverless environment version 4 or newer (Spark ML support). Raise
`sample_frac` for more data and longer runs; results are seeded (`SEED = 42`).
