# 01 Bronze ingest

## What we did
We loaded the 12 monthly 2024 BTS "Reporting Carrier On-Time Performance" files into one Delta table,
`bronze_ontime`, without changing any values. Every column is kept as a string, and we added three
lineage columns: `_source_file` (which CSV the row came from), `_ingest_ts` (when we loaded it) and
`_source_month` (used to partition the table).

## Why this stage exists
Bronze is our safety copy inside Databricks. If a cleaning rule in Silver turns out to be wrong, we
rebuild Silver from Bronze instead of downloading from BTS again. Keeping the raw strings also means a
value like `0740` (a departure time) can never be silently turned into the number 740 at load time.

## How it works
1. Lists the CSV files in `/Volumes/workspace/eas587/raw/bts/` and prints their sizes.
2. Reads all of them in one `spark.read.csv` call with `header=True` and `inferSchema=False`.
3. Drops the empty trailing column (`_cNN`) that BTS creates by ending every line with a comma.
4. Writes `bronze_ontime` partitioned by month, then writes `bronze_ingest_log` with rows, date range
   and carrier count per file.
5. Prints the null share of the columns we use later, straight from the raw strings.

## What we tried, what worked, what did not
- **`inferSchema=True` (dropped).** It makes Spark read the data twice, and it guesses types from the
  values it sees, which can turn hhmm times and codes into numbers. Typing is done on purpose in Silver.
- **Reading the zip files directly (dropped).** Spark cannot read inside `.zip` archives, so we unzip on
  the laptop before uploading. The CSVs total about 3 GB.
- **Downloading from BTS inside Databricks (dropped).** Free Edition serverless can only reach a short
  list of trusted sites, so we upload the files to a Unity Catalog volume instead.
- **Lineage with `_metadata.file_name` (kept).** It works on serverless and costs nothing.

## Inputs
12 CSVs named `On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_2024_<M>.csv` in the `bts`
folder of the volume (download steps: `data/raw/README.md` or `src/data_access.py` from Phase 2).

## Outputs
| Table | Grain | Notes |
|---|---|---|
| `bronze_ontime` | one raw BTS row | all ~110 BTS columns as strings, partitioned by `_source_month` |
| `bronze_ingest_log` | one source file | row count, first and last date, carriers |

## How to reproduce
Run `_common` once (creates the schema and volume), upload the CSVs, then run `01_bronze_ingest`.
No earlier stage is needed. Check: the printed Bronze total should equal the Phase 2 raw count of
**7,079,061** rows.

## Results from our run
All 12 files loaded into **7,079,061 rows**, an exact match with the Phase 2 raw count, so nothing was lost
moving to Databricks. Bronze has **112 columns**: the 109 BTS columns plus our 3 lineage columns. In the raw
strings, `Tail_Number` is empty on 0.28% of rows and `DepTime` on 1.31% (mostly flights that never left).
