# 03 Gold build

## What we did
We built the curated tables that the models and the two use cases read. Most of the professor's
Phase 2 questions are answered by a Gold table built here.

## Why this stage exists
Silver is one row per flight. The research questions need other shapes: one row per **aircraft turn**
(for cascades), per **carrier** (for resilience), per **airport and day** (for weather and ai_query),
per **aircraft** (for "same route?"). Building them once in Gold keeps the analysis notebooks short and
makes every number traceable to one table.

## How it works
| Section | Table | How |
|---|---|---|
| 1 Congestion | inside `gold_flights` | counts of scheduled flights per origin-hour, destination-hour and origin-day, counted over completed **and** cancelled flights |
| 2 Rotations | inside `gold_flights` | Spark window over tail number and day, ordered by scheduled departure: `leg_of_day`, `prev_arr_delay` (only if the previous leg landed where this one departs), `prev_origin`, `prev_early`, `sched_turn_min`, `first_leg_dep_delay` |
| 3 Turns | `gold_rotation_pairs` | one row per turn, with `absorbed` (inbound 15+ late but departed under 15) and `passed_on_min` |
| 4 Carry-over by carrier | `gold_carryover_bins`, `gold_carryover_by_carrier` | Phase 2 method (median departure delay per 15-min inbound bin, then a line through the medians) plus least squares on raw turns, per carrier and for `ALL` |
| 5 Does it grow? | `gold_chain_growth` | aircraft-days grouped by how late the first flight left; median delay on legs 1 to 7 |
| 6 Connection cities | `gold_connection_cities` | per turn airport: absorb rate, median minutes passed on, median scheduled turn |
| 7 Same route? | `gold_tail_routes`, `gold_tail_route_buckets` | per aircraft: distinct routes, share on top route, share of days repeating the previous day's sequence; bucketed by route loyalty |
| 8 Carriers | `gold_carrier_scorecard`, `gold_carrier_monthly`, `gold_dim_carrier` | rates per flight, share of U.S. flights, cancellations, early arrivals, cause shares, a resilience rank (average of 4 ranks) |
| 9 Top 15 by carrier | `gold_airport_carrier_top15` | Phase 2 top-15 delay airports, split by carrier (min 300 flights) |
| 10 Airport-day | `gold_airport_daily` | flights, delay rate, cause minutes and cancellations per airport per day |

## What we tried, what worked, what did not
- **Previous leg without the location check (rejected).** Without "previous leg landed here", a cancelled
  leg in the middle of the day would link two unrelated flights. Same rule as Phase 2.
- **Theil-Sen per carrier (replaced).** Phase 2 used Theil-Sen on binned medians in scipy. In Spark we use
  `regr_slope` on the bin medians (already outlier-resistant) and add least squares on raw turns as a
  second estimate; if the two agree, the per-carrier slopes are trustworthy.
- **Bins with few turns (filtered).** Small carriers have thin bins at long delays, so bins need 100+
  turns; the raw-turn slope covers carriers that fail this.
- **Normalizing by volume.** All carrier measures are per flight or per turn, and the scorecard shows
  `share_of_us_flights` next to them, which is how we answer "measure carrier to volume".
- **Route sequence per day.** `collect_list` of (departure time, route) sorted, joined into one string,
  then compared with the previous flying day using `lag`.

## Inputs
`silver_flights`, `silver_cancelled_diverted` (stage 02).

## Outputs
The tables listed above, all in `workspace.eas587`.

## How to reproduce
Run `03_gold_build` after 02. Cell 4 prints the carry-over table, which should show an `ALL` slope near
the Phase 2 value of 0.93.

## Results from our run
- **Carry-over:** across all carriers each inbound minute adds **0.90** minutes to the next departure with
  the Phase 2 bin-median method (Phase 2: 0.93) and **0.80** with least squares on raw turns. Only **27%** of
  planes that land 15+ minutes late still leave on time.
- **By carrier:** ultra low cost carriers pass on almost everything (Spirit 1.00, Frontier 1.03, Allegiant
  1.01, group 0.97 with 18% absorbed); regional carriers absorb the most (group 0.74, 36% absorbed;
  Republic 42%). Southwest absorbs least (13%) and plans the shortest turns (median 45 min); United absorbs
  38% with 72-minute turns. Envoy's binned fit is unreliable (slope 0.43 with an intercept of 34), so we
  use its raw-turn slope of 0.65.
- **Does it grow?** No. For planes whose first flight left 30 to 59 minutes late, the median departure
  delay falls from 41 minutes on leg 1 to 24, 13, and 8 by leg 7.
- **Same route?** No. The median aircraft flew 281 distinct routes in 2024 and repeated the previous
  day's exact sequence on 2% of its days; 4,985 of 5,914 aircraft (84%) put under 5% of flights on any one
  route. The 208 more route-loyal aircraft absorbed late arrivals more often (39% vs 26%), but they are a
  small, different group (often short shuttle-style routes), so we read this as a pattern, not a cause.
  The "very loyal" group has only 4 aircraft and is left out.
- **Tables:** `gold_airport_daily` holds 119,496 airport-days; `gold_airport_carrier_top15` 115 airport x
  carrier rows.
