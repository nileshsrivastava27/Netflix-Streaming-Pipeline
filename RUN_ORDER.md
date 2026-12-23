# Netflix pipeline: run order

Files 03, 06 and 07 have the bug fixes. The others are your originals.

## Step 0. `00_ingest_lookups_to_bronze.py` (replaces the ADF pipeline)
- Upload the 4 lookup CSVs (`netflix_cast.csv`, `netflix_category.csv`, `netflix_countries.csv`, `netflix_directors.csv`) to `bronze/lookup_uploads/` in the storage account. You can use the Azure portal or Storage Explorer. Don't put them in `raw`: Auto Loader reads everything in `raw`, subfolders included, so they would end up mixed into netflix_titles.
  - To pull them from GitHub instead, set the `source_base` widget to the repository's raw URL for the folder that holds them.
- Run the notebook. It writes `bronze/netflix_<name>/netflix_<name>.csv` for each table and prints row counts.
- Upload `netflix_titles.csv` to the `raw` container, and keep it the only file there. Auto Loader picks it up from there.
- Alternative: rebuild this step as an ADF Copy pipeline, if you want ADF in the project.

## Step 1. `01_autoloader_raw_to_bronze.py`
Run it by hand as a notebook. It streams `raw` into `bronze/netflix_titles` (Delta), using a 10-second trigger.
- Before the first run: the catalog in `CREATE SCHEMA` has to exist. The name is spelled `neflixdata_catalog`, so check that it matches yours. Running the notebook again fails at that line unless you change it to `CREATE SCHEMA IF NOT EXISTS`.
- Wait until the first batch has written data to bronze, then stop the stream. It keeps running until you stop it.

## Step 2. Databricks Job 1: silver lookup tables
- Task `Lookup_Array` runs `02_lookup_array.py`. It publishes the task value `my_array`.
- Task `bronze_to_silver` is a **For each** task over `{{tasks.Lookup_Array.values.my_array}}`. It depends on Lookup_Array.
  The nested task runs `03_silver_lookup_tables.py` with parameters `sourcefolder = {{input.sourcefolder}}` and `targetfolder = {{input.targetfolder}}`.

## Step 3. Databricks Job 2: silver titles
- Task `FactTable_RunSchedule` runs `04_weekday_schedule.py`. Job parameter `weekday` takes an integer, for example 7.
- Task `IfWeekDay` is an **If/else** task: `{{tasks.FactTable_RunSchedule.values.weekoutput}} == 7`.
  - True: `Silver_Transformations` runs `05_silver_titles_transformations.py`. It reads from bronze/netflix_titles and writes to silver/netflix_titles.
  - False: `Weekday_Number` runs `06_weekday_number.py`. It only prints the value.
- To build silver titles, run with `weekday = 7`. Step 1 has to finish first.

Steps 2 and 3 don't depend on each other. Both have to finish before step 4.

## Step 4. DLT (Lakeflow) pipeline: gold
Create a DLT pipeline that uses `07_dlt_gold.py` as its source. Don't run it as a regular notebook, because `import dlt` only works inside a pipeline.
For the first update after the fixes, use **Full refresh**, since the gold tables changed from streaming to batch.
It creates gold_netflixdirectors, gold_netflixcast, gold_netflixcountries, gold_netflixcategory and gold_netflixtitles.
