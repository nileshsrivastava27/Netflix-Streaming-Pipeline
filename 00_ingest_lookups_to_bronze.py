# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Ingest the 4 lookup CSVs into bronze (stands in for the ADF pipeline)
# MAGIC
# MAGIC Writes bronze/netflix_<name>/netflix_<name>.csv for cast, category, countries and directors.
# MAGIC `source_base` can be:
# MAGIC - an https URL to the folder holding the CSVs, such as a GitHub "raw" URL like https://raw.githubusercontent.com/<user>/<repo>/main/<folder>
# MAGIC - or a storage or Volume path where you uploaded the CSVs, such as /Volumes/<catalog>/<schema>/<volume> or abfss://bronze@netflixdatastore.dfs.core.windows.net/lookup_uploads

# COMMAND ----------

# DBTITLE 1,Set source/bronze paths from volume
# All CSVs are uploaded to this Unity Catalog volume
volume_path = "/Volumes/netflix/streaming_b/vol_ext_net"

# Only the 4 lookup tables here; netflix_titles.csv belongs in `raw` for Auto Loader (notebook 01)
tables = ["netflix_cast", "netflix_category", "netflix_countries", "netflix_directors"]

# Source folder holding the uploaded CSVs; destination is a bronze/ folder per table in the same volume
source_base = volume_path
bronze = f"{volume_path}/bronze"

# Sanity check: every lookup CSV must exist before the copy cell runs
files = {item.name for item in dbutils.fs.ls(volume_path) if not item.isDir()}
missing = [f"{t}.csv" for t in tables if f"{t}.csv" not in files]
assert not missing, f"Missing lookup CSVs in {volume_path}: {missing}"
print("Found all 4 lookup CSVs:", sorted(f for f in files if f != "netflix_titles.csv"))

# COMMAND ----------

import urllib.request

for t in tables:
    src = f"{source_base}/{t}.csv"
    dst = f"{bronze}/{t}/{t}.csv"
    if source_base.startswith("http"):
        with urllib.request.urlopen(src) as r:
            text = r.read().decode("utf-8-sig")  # strip BOM so the first column name is clean
        dbutils.fs.put(dst, text, overwrite=True)
    else:
        dbutils.fs.cp(src, dst)
    print(f"copied {src} -> {dst}")

# COMMAND ----------

# Quick check: row counts per table
for t in tables:
    n = spark.read.option("header", True).csv(f"{bronze}/{t}").count()
    print(t, n)

# COMMAND ----------

# DBTITLE 1,Add new lookup rows to the bronze tables
# Notebook 08 fills the bronze lookup tables only when it creates them. After that, this cell adds the rows of every
# show_id a table doesn't have yet. On the very first run the tables don't exist, and notebook 08 loads everything.
value_columns = {
    "netflix_cast": "cast",
    "netflix_category": "listed_in",
    "netflix_countries": "country",
    "netflix_directors": "director",
}

for t, value_column in value_columns.items():
    table = f"netflix.streaming_b.{t}"
    if not spark.catalog.tableExists(table):
        print(f"{table} doesn't exist yet; notebook 08 creates and fills it")
        continue
    existing = spark.table(table)
    id_type = existing.schema["show_id"].dataType.simpleString()
    before = existing.count()
    spark.read.option("header", True).schema(f"`{value_column}` STRING, show_id {id_type}").csv(f"{bronze}/{t}")\
        .filter("show_id IS NOT NULL")\
        .join(existing.select("show_id").distinct(), "show_id", "left_anti")\
        .select(value_column, "show_id")\
        .write.mode("append").saveAsTable(table)
    print(f"{table}: added {spark.table(table).count() - before} rows")
