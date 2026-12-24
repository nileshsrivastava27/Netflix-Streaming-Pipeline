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
