# 07 Use cases

This notebook pulls the evidence together for our two use cases. Every finding sentence is generated from
the tables (so a re-run updates it) and saved to `gold_key_findings`; every chart is saved as a PNG to
`/Volumes/workspace/eas587/raw/figures/` for the slides.

## UC1 Delay cascades, and who stops them
- **Question:** When an aircraft arrives late, how much of that lateness reaches its next flight, does it
  grow through the day, and what absorbs it (turn buffers, early arrivals, airports, route patterns)? Which
  carriers handle cascades best once their size is accounted for, and does Spirit's November 2024 bankruptcy
  show up in its operations?
- **Why it matters:** late-arriving aircraft is the largest single delay cause (about 4 in 10 delay minutes
  in Phase 2). Knowing where cascades stop tells airlines where an extra few minutes of turn time buys the
  most, and size-fair carrier comparisons say more than raw delay counts.
- **Who benefits:** airline network and schedule planners (where to add turn buffer), airport operations
  (which connection airports pass delays on), passengers choosing an airline or a connection, and analysts
  watching airline health.
- **Data and models:** BTS On-Time 2024 (primary); `gold_rotation_pairs`, `gold_carryover_by_carrier`,
  `gold_chain_growth`, `gold_connection_cities`, `gold_tail_routes`, `gold_carrier_scorecard`,
  `gold_carrier_monthly`, `gold_airport_carrier_top15`; Task B regression (`gold_absorption_*`) from 05;
  the blind carrier review (`gold_ai_carrier_review`) from 06.
- **Analysis:** carry-over slope and absorb rate per carrier and carrier group; delay by leg for planes whose
  first flight was 30-59 min late; absorb rate by planned turn time; the early-arrival effect; busiest
  connection airports; route loyalty of tail numbers; size vs late arrivals; resilience ranking; top-15
  airports by carrier; Spirit's monthly flights and on-time rate against every other carrier; early-arrival
  padding.
- **Evidence:** `uc1_carryover_by_carrier.png`, `uc1_chain_growth.png`, `uc1_turn_buffer.png`,
  `uc1_connection_cities.png`, `uc1_carrier_size_vs_delay.png`, `uc1_top15_airports_by_carrier.png`,
  `uc1_spirit_case_study.png`, findings UC1.
- **What we learned:** most of a late plane's delay reaches its next flight (0.80 to 0.90 minutes per minute),
  and only 27% of late arrivals are absorbed. But delays do not snowball through the day: planes that start
  30 to 59 minutes late are down to a median of 8 minutes late by their 7th leg. What absorbs delay is schedule
  slack: 63% of late planes leave on time with a 2-hour turn versus 9% with a turn under 45 minutes, and
  after an early arrival only 10% of next departures are late (47% otherwise). Planes do not keep to fixed
  routes (median 281 routes a year), so a delay can travel anywhere in a carrier's network.
  Carriers: size does not decide reliability (correlation -0.06). Ultra low cost carriers pass on almost all
  delay (slope 0.97, 18% absorbed) while regionals absorb the most (36%); Hawaiian, SkyWest and Envoy rank most
  resilient, Spirit, Allegiant and Frontier weakest. Inside one airport carriers differ widely (BWI: 13% vs 34%
  late). Republic lands early on 73% of flights, a sign of padded schedules. On the bankruptcy question,
  Spirit's on-time record was poor but not unique (12th of 15); its clearest signal was capacity, cutting
  monthly flights 8% from January to December while the typical carrier grew 15%, the biggest cut of any
  carrier. A blind LLM review rated it only "moderate". With one bankruptcy this is a case study, not a predictor.
- **Practical value:** the cheapest place to stop a cascade is the turn buffer at the first stops of the
  day, and carriers with tight turns (Southwest, the ultra low cost carriers) are where it matters most.

## UC2 Predicting 15+ minute departure delays, and explaining the worst days
- **Question:** How well, and how early, can we predict that a departure will leave 15+ minutes late, what
  does weather add, and what drove the worst disruption days of 2024?
- **Why it matters:** a day-ahead warning lets passengers and airlines plan; an at-gate warning lets operations
  protect connections; knowing why the worst days happened separates problems airlines can fix (their own
  operations) from ones they cannot (storms).
- **Who benefits:** airline operations control centres, airports staffing for bad days, travellers and travel
  apps, and the professor's question about July weather along the Texas-to-Baltimore corridor.
- **Data and models:** BTS On-Time 2024 plus NOAA GHCN-Daily weather for 37 airports (secondary);
  `gold_flights_weather`; logistic regression, random forest and GBT on feature sets A/B/C
  (`gold_model_results`); weather evidence tables from 04; ai_query labels of the 80 worst airport-days from 06.
- **Analysis:** model comparison against baselines; feature importance; calibration; weather lift; BTS cause
  codes on storm days; July corridor check; LLM-labelled drivers of the worst airport-days.
- **Evidence:** `uc2_model_comparison.png`, `uc2_feature_importance.png`, `uc2_weather_effect.png`,
  `uc2_corridor_july.png`, `uc2_ai_drivers.png`, findings UC2.
- **What we learned:** the schedule alone barely predicts delays (PR AUC 0.26, base rate 0.17). Adding weather,
  our secondary source, lifts a gradient-boosted model to 0.40, and adding the inbound plane's delay lifts it to
  0.71 (78% precision, 53% recall), so the cascade from UC1 is the strongest single signal. The professor's July
  theory holds: corridor airports had thunderstorms on 41% of July days and 36% late departures, versus 17% and
  28% elsewhere. Airlines code only 12% of storm-day delay minutes as weather. ai_query explained the 80 worst
  days usefully but needed checking (55% agreement after two prompt revisions); it correctly picked out Delta's
  July 19 to 23 meltdown, while a naive "predict the delay" use scored worse than chance (ROC AUC 0.46 vs 0.73).
- **Practical value:** a day-ahead risk score is possible, and a much sharper one is available at the gate.

## Questions that remain unanswered
- How much of the day-ahead score survives with real weather **forecasts** instead of observed weather?
- Is the route-loyalty pattern causal, or just a sign of which carriers fly shuttle routes?
- What do early arrivals and padded schedules cost in dollars (we can measure minutes, not money)?
- Does Spirit's capacity signal repeat for other struggling carriers in other years?

## Inputs, outputs, reproduce
Reads tables from 03 to 06. Writes `gold_turn_buffer_effect`, `gold_tail_routes_by_group`,
`gold_key_findings` and the PNG figures. Run `07_use_cases` after 06.
