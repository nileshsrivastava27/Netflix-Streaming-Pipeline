# Netflix pipeline: run order

Everything runs on Databricks with Unity Catalog. The file numbers are not the run order: `08` runs second, straight after `00`.

| Order | File | How to run it |
|---|---|---|
| 1 | `00_ingest_lookups_to_bronze.py` | Notebook, by hand |
| 2 | `08_create_bronze_silver_tables.ipynb` | Notebook, by hand |
| 3 | `01_autoloader_raw_to_bronze.py` | Notebook, by hand |
| 4 | `02_lookup_array.py`, `03_silver_lookup_tables.py` | Databricks Job 1 |
| 5 | `04_weekday_schedule.py`, `05_silver_titles_transformations.py`, `06_weekday_number.py` | Databricks Job 2 |
| 6 | `07_dlt_gold.py` | Declarative pipeline (formerly DLT) |

## Before you start
- These must already exist, because no notebook creates them: the catalog `netflix`, the schemas `netflix.streaming_b` (bronze) and `netflix.streaming_s` (silver), and the volume `netflix.streaming_b.vol_ext_net`.
- Upload all 5 CSVs to the top level of the volume, `/Volumes/netflix/streaming_b/vol_ext_net/`: `netflix_cast.csv`, `netflix_category.csv`, `netflix_countries.csv`, `netflix_directors.csv` and `netflix_titles.csv`.

## Step 1. `00_ingest_lookups_to_bronze.py`
Copies each of the 4 lookup CSVs to `bronze/netflix_<name>/` inside the volume and prints row counts. It stops with an error if a lookup CSV is missing.

## Step 2. `08_create_bronze_silver_tables.ipynb`
Creates the bronze and silver tables. The 4 bronze lookup tables are filled from the files step 1 wrote. The bronze titles table and all silver tables start empty.
- It uses `CREATE TABLE IF NOT EXISTS`, so running it again does not refresh existing tables. If a lookup CSV changes, run step 1 again, drop that table in `netflix.streaming_b`, then run this notebook again.

## Step 3. `01_autoloader_raw_to_bronze.py`
Copies `netflix_titles.csv` into `raw/` inside the volume if it isn't there yet, then loads it into `netflix.streaming_b.netflix_titles` with Auto Loader. The write uses an `availableNow` trigger, so it finishes on its own.
- Keep `netflix_titles.csv` the only file in `raw/`. The notebook stops with an error if it finds anything else there.
- Files that were already loaded are skipped on later runs.

## Step 4. Databricks Job 1: silver lookup tables
- Task `Lookup_Array` runs `02_lookup_array.py`. It publishes the task value `my_array`.
- Task `bronze_to_silver` is a **For each** task over `{{tasks.Lookup_Array.values.my_array}}`. It depends on `Lookup_Array`.
  The nested task runs `03_silver_lookup_tables.py` with parameters `sourcefolder = {{input.sourcefolder}}` and `targetfolder = {{input.targetfolder}}`. It writes to `netflix.streaming_s`.

## Step 5. Databricks Job 2: silver titles
- Task `FactTable_RunSchedule` runs `04_weekday_schedule.py`. Job parameter `weekday` takes an integer, for example 7.
- Task `IfWeekDay` is an **If/else** task: `{{tasks.FactTable_RunSchedule.values.weekoutput}} == 7`.
  - True: `Silver_Transformations` runs `05_silver_titles_transformations.py`. It reads `netflix.streaming_b.netflix_titles` and writes `netflix.streaming_s.netflix_titles`.
  - False: `Weekday_Number` runs `06_weekday_number.py`. It only prints the value.
- To build silver titles, run with `weekday = 7`.

Steps 4 and 5 don't depend on each other. Both have to finish before step 6.

## Step 6. Declarative pipeline: gold
Create a pipeline that uses `07_dlt_gold.py` as its source, and choose the catalog and schema for the gold tables in the pipeline settings. Don't run it as a regular notebook, because `pyspark.pipelines` only works inside a pipeline.

It creates `gold_netflixdirectors`, `gold_netflixcast`, `gold_netflixcountries`, `gold_netflixcategory` and `gold_netflixtitles`, plus two intermediate views, `gold_stg_netflixtitles` and `gold_trns_netflixtitles`.
