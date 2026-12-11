# Predicting & Explaining Flight-Delay Cascades Across the U.S. Air Network

**EAS 587 · Data-Intensive Computing · Fall 2026**  
**Team:** Lahari Talasila, Karthika Sundararajan

---

## Project Goal

We study **what drives significant (15+ minute) flight delays and how they cascade through the U.S. air network**. Using 7.08 million BTS flight records (2024) and NOAA airport weather data, we answer two research questions:

| Use Case | Question | Who Benefits |
|----------|----------|--------------|
| **UC1: Delay Cascades** | When a plane arrives late, how much delay reaches its next flight? Does it grow through the day? Which carriers handle cascades best? | Airline schedulers, airport ops, passengers choosing connections |
| **UC2: Delay Prediction** | How early and how well can we predict a 15+ minute delay? What drove the worst disruption days? | Airline operations, airports, travel apps |

---

## Phase 3 Deliverables (Final)

| Deliverable | Location |
|-------------|----------|
| **Databricks Pipeline** | [`databricks/`](databricks/) — 8 notebooks (Bronze → Silver → Gold → ML → ai_query) |
| **Secondary Data** | NOAA GHCN-Daily weather for 37 airports |
| **Machine Learning** | Spark ML: Logistic Regression, Random Forest, GBT (PR AUC 0.71) |
| **ai_query() Integration** | LLM labels 80 worst disruption days with structured JSON |
| **Presentation** | [`EAS587_Phase3_UB.pptx`](EAS587_Phase3_UB.pptx) — 26 slides, UB template |

**Start here:** [`databricks/README.md`](databricks/README.md) has the full guide, run order, and how every piece of professor feedback is addressed.

---

## Repository Structure

```
eas587-project/
├── README.md                    # This file
├── EAS587_Phase3_UB.pptx        # Final presentation (UB template)
│
├── databricks/                  # Phase 3: Databricks pipeline (the main deliverable)
│   ├── README.md                # Guide, run order, feedback mapping
│   ├── _common.py               # Shared settings for all notebooks
│   ├── run_all.py               # Runs stages 01-08 in order
│   ├── 01_bronze_ingest/        # Raw CSV → Delta tables
│   ├── 02_silver_clean/         # Type, validate, clean (7.08M → 6.97M flights)
│   ├── 03_gold_build/           # Analysis-ready tables (cascade, carrier, airport)
│   ├── 04_secondary_data/       # NOAA weather integration
│   ├── 05_modeling/             # Spark ML classifiers and regressors
│   ├── 06_ai_query/             # LLM labeling with ai_query()
│   ├── 07_use_cases/            # Findings and figures for UC1 and UC2
│   └── 08_dashboard_results_story/  # Final story notebook and dashboard
│
├── presentation/                # Presentation build script
│   ├── README.md
│   └── build_phase3_pptx.py     # Regenerates PPTX from charts
│
├── src/                         # Phase 1/2: local Python pipeline (kept for history)
│   ├── pipeline.py              # Entry point for Phase 2
│   ├── data_access.py           # BTS data download
│   ├── data_cleaning.py         # Cleaning logic (ported to Spark in Phase 3)
│   ├── data_sampling.py         # Sampling utilities
│   ├── analytics.py             # Phase 2 EDA
│   └── eda.py                   # Exploratory analysis
│
├── data/                        # Phase 2 local data (not committed, reproducible)
├── figures/                     # Phase 2 figures
├── reports/                     # Phase 2 summary tables
├── notebooks/                   # Phase 2 Jupyter notebook
│
├── research_plan.md             # Phase 1 research plan
├── phase2_report.md             # Phase 2 report
└── requirements.txt             # Python dependencies (Phase 1/2 local work)
```

---

## Data Sources

| Source | Description | License |
|--------|-------------|---------|
| **BTS On-Time Performance** | 7.08M U.S. domestic flights (2024), 12 monthly CSVs | U.S. Public Domain |
| **NOAA GHCN-Daily** | Daily weather observations at 37 airport stations | U.S. Public Domain |

---

## How to Reproduce Phase 3

See [`databricks/README.md`](databricks/README.md) for complete instructions. Summary:

1. **Import notebooks** into Databricks (Free Edition works)
2. **Upload data** to the Unity Catalog volume:
   - `raw/bts/` — 12 monthly BTS CSVs
   - `raw/weather/` — 37 NOAA station CSVs (use `04_secondary_data/download_weather.sh`)
3. **Run notebooks 01–08** in order (or use `run_all.py`)
4. **Total time:** ~1 hour on serverless compute

---

## Earlier Phases (kept for reference)

### Phase 2: Local pandas pipeline

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python src/pipeline.py --year 2024 --months 1 2 3 4 5 6 7 8 9 10 11 12
```

### Phase 1: Research plan

See [`research_plan.md`](research_plan.md) for the original project proposal.
