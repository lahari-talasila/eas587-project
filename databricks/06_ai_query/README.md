# 06 ai_query()

## What we did
Our data tells us **when** and **where** delays spiked (January, July, late December) but not **why**.
Answering "why" for the worst airport-days by hand means reading weather logs, cause codes and carrier
numbers one day at a time. We gave that job to an LLM through Databricks `ai_query()`, running in SQL
over a Gold table, and then checked its answers against our own data instead of trusting them.

## How our approach changed
| Step | What we tried | Why / what happened |
|---|---|---|
| 1 | One test call | confirms the endpoint works in the workspace |
| 2 | **Naive use:** ask the LLM to predict 15+ min delays for 200 test flights from a text description | compared with our GBT on the same 200 flights (ROC AUC). This is the "did not work" baseline: an LLM is not a substitute for a model trained on 7 million flights |
| 3 | **Prompt v1:** "Why were flights delayed here on this day?" + facts, free text | readable, but 80 paragraphs cannot be counted, compared or checked |
| 4 | **Prompt v2 (final):** fixed categories through `responseFormat` (JSON schema with an enum), evidence list, confidence, and a separate `known_event` field for real-world events | answers become a table we can aggregate by month and validate |
| 5 | **Validation:** rule-based second opinion from the same facts; count "weather" claims on days with no weather observed | shows where the LLM is reliable and where it guesses |
| 5b | **Prompt v3:** after reading v2's disagreements, added the domain knowledge it lacked (airlines code storm delays as NAS or late aircraft, not weather; one carrier that is both the hardest hit locally and the top canceller nationwide on a bad national day points to an airline meltdown), and fixed the second-opinion rule to check for an airline meltdown first | v2 is kept as `gold_ai_disruption_labels_v2`; both versions are scored on the same rule in `gold_ai_prompt_comparison` |
| 6 | **Blind carrier review:** scorecards with names hidden (Carrier A..O); LLM rates operational stress | answers the professor's bankruptcy question without the LLM using what it already knows about Spirit |

Prompt design choices in v2: classify from the given facts only; give decision hints (one carrier far
worse = airline problem, high late-aircraft share with calm weather = cascade); allow `unclear`; keep any
outside knowledge in `known_event` so it can be verified separately; limit explanations to 40 words.
`failOnError => false` keeps one bad row from failing the batch.

## Why it adds value
- Turns 80 disruption days into a labelled table, `gold_ai_disruption_labels`, that explains what drove
  the monthly spikes (chart `uc2_ai_drivers` in stage 07).
- The `known_event` field can surface real 2024 events, which we then confirm in the data (for example,
  if one carrier dominates cancellations nationwide on the same days).
- The blind review is a fair test of whether operational numbers alone flag a struggling carrier.

## What worked and what did not
Results so far from our run: the naive LLM scored ROC AUC **0.458** against our GBT's **0.730** on the same 200
flights (worse than a coin flip). Prompt v2 agreed with the rule-based check on only **30%** of 80 days, with 0 errors
and 0 weather claims on days without weather. Reading the disagreements: on 29 thunderstorm days v2 said "cascade"
because it trusted the cause codes, while on the Delta days of July 19 to 23 the LLM was right and the old rule was
wrong. The blind carrier review rated American and Frontier as high stress and Spirit as moderate.
Scored on the same, fairer rule, agreement went from **40% (v2) to 55% (v3)**. v3 fixed the main v2
mistake (24 thunderstorm days now labelled as thunderstorms) but over-corrected: on about 15 storm days at
big hubs it says "airline failure", because the hub's main carrier is naturally both the hardest hit and the
top canceller on a storm day. It named no real-world events, which is cautious rather than wrong. We stopped
at v3: the remaining gap is understood, and the lesson is that LLM labels are a useful first pass that must
be checked. Spirit (blind "Carrier L") was rated moderate; American and Frontier were rated high.
From building it:
- A first version produced empty prompts for some rows, because `concat()` returns NULL if any one
  value is NULL (for example a station with no gust reading). A small `txt()` helper now replaces
  missing values with "n/a".

## Live demo
`demo_ai_query.sql` runs the final v3 prompt on one disruption day (ATL, July 19, 2024) in about 5 seconds,
showing the facts that go in and the structured label that comes out. Change the airport and date to demo another day.

## Inputs
`gold_model_predictions`, `gold_airport_daily_weather`, `gold_flights`, `silver_cancelled_diverted`,
`gold_carrier_scorecard`, `gold_carrier_monthly`.

## Outputs
`ai_naive_predictions`, `ai_disruption_facts`, `ai_v1_free_text`, `gold_ai_disruption_labels`,
`gold_ai_label_validation`, `gold_ai_driver_by_month`, `gold_ai_carrier_review`.

## How to reproduce
Run `06_ai_query` after 05. The `llm_endpoint` widget defaults to
`databricks-meta-llama-3-3-70b-instruct`; if your workspace lists a different chat model under
**Serving**, put its name in the widget. About 300 LLM calls in total.
