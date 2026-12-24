# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Append new title records to the streaming source
# MAGIC
# MAGIC Each run writes one new CSV of made-up sample titles into `raw/` on the volume, next to netflix_titles.csv.
# MAGIC The next run of notebook 01 (Auto Loader) loads only that file into bronze.
# MAGIC
# MAGIC New records go in a new file because Auto Loader processes each file once: rows added to netflix_titles.csv
# MAGIC itself after its first load would not be picked up reliably.
# MAGIC
# MAGIC It also adds matching cast, category, country and director rows to the four bronze lookup tables.
# MAGIC Those tables are created by notebook 08, so run that one first.

# COMMAND ----------

dbutils.widgets.text("num_records", "20")
num_records = int(dbutils.widgets.get("num_records"))
assert num_records > 0, "num_records must be at least 1"

volume_path = "/Volumes/netflix/streaming_b/vol_ext_net"
raw_path = f"{volume_path}/raw"
dbutils.fs.mkdirs(raw_path)

# COMMAND ----------

# DBTITLE 1,Find the next free show_id
# Sample ids start at 90,000,000, above every id in the original file, so they never collide and are easy to filter out.
# Read them from raw/ rather than bronze: raw/ also has files the stream hasn't loaded yet.
FIRST_SAMPLE_ID = 90_000_000
INT_MAX = 2_147_483_647  # the lookup tables store show_id as INT

last_id = None
if dbutils.fs.ls(raw_path):
    last_id = (
        spark.read.option("header", True).csv(raw_path)
        .selectExpr("try_cast(show_id AS BIGINT) AS show_id")
        .filter(f"show_id BETWEEN {FIRST_SAMPLE_ID} AND {INT_MAX}")
        .agg({"show_id": "max"})
        .first()[0]
    )
next_id = FIRST_SAMPLE_ID if last_id is None else last_id + 1
print("First new show_id:", next_id)

# COMMAND ----------

# DBTITLE 1,Generate the new records
import csv
import io
import random
from datetime import datetime, timezone

# Same columns, in the same order, as netflix_titles.csv
columns = ["duration_minutes", "duration_seasons", "type", "title", "date_added",
           "release_year", "rating", "description", "show_id"]
ratings = ["TV-MA", "TV-14", "TV-PG", "R", "PG-13", "PG", "TV-Y7", "TV-G"]
adjectives = ["Midnight", "Silent", "Golden", "Broken", "Hidden", "Electric", "Distant", "Crimson"]
nouns = ["Harbor", "Kingdom", "Signal", "Garden", "Highway", "Mirror", "Orchestra", "Winter"]

now = datetime.now(timezone.utc)
rows = []
for show_id in range(next_id, next_id + num_records):
    is_movie = random.random() < 0.7  # about the same movie/TV mix as the original file
    rows.append({
        "duration_minutes": random.randint(70, 180) if is_movie else "",
        "duration_seasons": "" if is_movie else random.randint(1, 8),
        "type": "Movie" if is_movie else "TV Show",
        "title": f"{random.choice(adjectives)} {random.choice(nouns)} (Sample {show_id})",
        "date_added": f"{now.month}/{now.day}/{now.year}",
        "release_year": random.randint(now.year - 10, now.year),
        "rating": random.choice(ratings),
        "description": "Generated sample record, not a real Netflix title.",
        "show_id": show_id,
    })

# COMMAND ----------

# DBTITLE 1,Write one new file into raw/
buffer = io.StringIO()
writer = csv.DictWriter(buffer, fieldnames=columns, lineterminator="\n")
writer.writeheader()
writer.writerows(rows)

new_file = f"{raw_path}/netflix_titles_{now:%Y%m%d_%H%M%S}.csv"
# overwrite=False: never replace a file the stream may already have loaded
dbutils.fs.put(new_file, buffer.getvalue(), overwrite=False)
print(f"Wrote {num_records} records to {new_file}")

# COMMAND ----------

# DBTITLE 1,Add matching lookup rows
# These go straight into the bronze lookup tables, which notebook 03 copies to silver. Notebook 08 reads the lookup
# CSVs only when it first creates the tables, so new CSV files would never reach them.
#
# Covers every sample title in raw/ that a table has no rows for, not just this run's. So if a run stops halfway,
# or notebook 08 recreates a table, the next run fills the gap without adding duplicates.
from pyspark.sql.functions import col

movie_categories = ["International Movies", "Dramas", "Comedies", "Action & Adventure", "Thrillers", "Documentaries"]
tv_categories = ["International TV Shows", "TV Dramas", "TV Comedies", "Crime TV Shows", "Docuseries", "Reality TV"]
countries = ["United States", "India", "United Kingdom", "Canada", "France", "Japan", "Spain", "South Korea"]

# table name -> (value column, function returning the values for one title)
lookups = {
    "netflix_cast": ("cast", lambda type_: [f"Sample Actor {n}" for n in random.sample(range(1, 101), random.randint(2, 5))]),
    "netflix_category": ("listed_in", lambda type_: random.sample(movie_categories if type_ == "Movie" else tv_categories, random.randint(1, 3))),
    "netflix_countries": ("country", lambda type_: random.sample(countries, random.randint(1, 2))),
    "netflix_directors": ("director", lambda type_: [f"Sample Director {random.randint(1, 30)}"]),
}

sample_titles = (
    spark.read.option("header", True).csv(raw_path)
    .selectExpr("try_cast(show_id AS BIGINT) AS show_id", "type")
    .filter(f"show_id BETWEEN {FIRST_SAMPLE_ID} AND {INT_MAX}")
)

for name, (value_column, make_values) in lookups.items():
    table = f"netflix.streaming_b.{name}"
    done = spark.table(table).selectExpr("try_cast(show_id AS BIGINT) AS show_id").distinct()
    missing = sample_titles.join(done, "show_id", "left_anti").collect()
    new_rows = [(value, t.show_id) for t in missing for value in make_values(t.type)]
    if new_rows:
        id_type = spark.table(table).schema["show_id"].dataType
        spark.createDataFrame(new_rows, f"`{value_column}` STRING, show_id BIGINT")\
            .withColumn("show_id", col("show_id").cast(id_type))\
            .write.mode("append").saveAsTable(table)
    print(f"{table}: added {len(new_rows)} rows for {len(missing)} titles")
