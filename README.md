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
| Later, to add new titles | `09_append_new_titles.py` | Its own Databricks job, then repeat 1 and 3 to 6 |

## Pipeline run
<img width="1456" height="727" alt="Screenshot 2026-12-25 at 00 36 03" src="https://github.com/user-attachments/assets/b4e1e1a9-9588-48fd-9c04-430c872eff7a" />

_Screenshot of an active pipeline run in Databricks, taken on 25 December 2026._

## Before you start
- These must already exist, because no notebook creates them: the catalog `netflix`, the schemas `netflix.streaming_b` (bronze) and `netflix.streaming_s` (silver), and the volume `netflix.streaming_b.vol_ext_net`.
- Upload all 5 CSVs to the top level of the volume, `/Volumes/netflix/streaming_b/vol_ext_net/`: `netflix_cast.csv`, `netflix_category.csv`, `netflix_countries.csv`, `netflix_directors.csv` and `netflix_titles.csv`.

## Step 1. `00_ingest_lookups_to_bronze.py`
Copies each of the 4 lookup CSVs to `bronze/netflix_<name>/` inside the volume and prints row counts. It stops with an error if a lookup CSV is missing.
- If the bronze lookup tables already exist, it also adds the rows of any `show_id` they don't have yet.

## Step 2. `08_create_bronze_silver_tables.ipynb`
Creates the bronze and silver tables. The 4 bronze lookup tables are filled from the files step 1 wrote. The bronze titles table and all silver tables start empty.
- It uses `CREATE TABLE IF NOT EXISTS`, so running it again does not refresh existing tables. Step 1 adds new titles' rows on its own. If you change existing rows in a lookup CSV, run step 1 again, drop that table in `netflix.streaming_b`, then run this notebook again.

## Step 3. `01_autoloader_raw_to_bronze.py`
Copies `netflix_titles.csv` into `raw/` inside the volume if it isn't there yet, then loads it into `netflix.streaming_b.netflix_titles` with Auto Loader. The write uses an `availableNow` trigger, so it finishes on its own.
- If `netflix_titles.csv` has gained new titles since the last run, it puts just those rows in a new `raw/netflix_titles_<timestamp>.csv` file, and only that file is loaded.
- Keep only those files in `raw/`. The notebook stops with an error if it finds a file whose name doesn't match `netflix_titles*.csv`.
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

## Adding new titles: `09_append_new_titles.py`
Run this whenever you want new records to flow through the pipeline.
- It adds generated sample titles to `netflix_titles.csv` at the top level of the volume, and matching rows to the 4 lookup CSVs. Existing rows stay as they are. It doesn't touch the tables.
- The parameter `num_records` sets how many titles to add (default 20). Their `show_id` values start at 90,000,000.
- The first run copies each original CSV to `backup/` in the volume. To undo everything it added to the files, copy those back.
- To create its job, add a **Notebook** task that points to `09_append_new_titles.py`. `jobs/append_new_titles_job.json` holds the same job for the Databricks CLI, with a daily schedule that starts paused.
- Afterwards, repeat step 1 and steps 3 to 6 to carry the new rows through to gold. Use `weekday = 7` in step 5.
