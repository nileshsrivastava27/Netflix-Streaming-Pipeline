# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Append new records to the source CSV files
# MAGIC
# MAGIC Each run adds made-up sample titles to netflix_titles.csv on the volume, and matching rows to netflix_cast.csv,
# MAGIC netflix_category.csv, netflix_countries.csv and netflix_directors.csv. Existing rows are kept as they are.
# MAGIC
# MAGIC This notebook only changes the CSV files. The next run of the pipeline loads the new rows into the tables:
# MAGIC notebook 01 for titles, notebook 00 for the four lookup tables.
# MAGIC
# MAGIC Before the first change, each original file is copied to `backup/` on the volume. That copy is never overwritten.

# COMMAND ----------

dbutils.widgets.text("num_records", "20")
num_records = int(dbutils.widgets.get("num_records"))
assert num_records > 0, "num_records must be at least 1"

volume_path = "/Volumes/netflix/streaming_b/vol_ext_net"
raw_path = f"{volume_path}/raw"
backup_path = f"{volume_path}/backup"
dbutils.fs.mkdirs(raw_path)
dbutils.fs.mkdirs(backup_path)

# Expected columns of each source file, in order
columns = {
    "netflix_cast": ["cast", "show_id"],
    "netflix_category": ["listed_in", "show_id"],
    "netflix_countries": ["country", "show_id"],
    "netflix_directors": ["director", "show_id"],
    "netflix_titles": ["duration_minutes", "duration_seasons", "type", "title", "date_added",
                       "release_year", "rating", "description", "show_id"],
}

# COMMAND ----------

# DBTITLE 1,Read the source files and find the next free show_id
import csv
import io

# Sample ids start at 90,000,000, above every id in the original files, so they never collide and are easy to filter out
FIRST_SAMPLE_ID = 90_000_000
INT_MAX = 2_147_483_647  # the lookup tables store show_id as INT


def read_bytes(path):
    with open(path, "rb") as f:
        return f.read()


def sample_ids(content):
    rows = csv.DictReader(io.StringIO(content.decode("utf-8-sig"), newline=""))
    ids = (int(r["show_id"]) for r in rows if (r["show_id"] or "").isdecimal())
    return [i for i in ids if FIRST_SAMPLE_ID <= i <= INT_MAX]


originals = {}
for name, expected in columns.items():
    originals[name] = read_bytes(f"{volume_path}/{name}.csv")
    header = next(csv.reader(io.StringIO(originals[name].decode("utf-8-sig"), newline="")))
    assert header == expected, f"{name}.csv has unexpected columns: {header}"

# raw/ counts too: it can hold sample titles that never went into netflix_titles.csv
raw_files = [read_bytes(f"{raw_path}/{f.name}") for f in dbutils.fs.ls(raw_path) if f.name.endswith(".csv")]
used_ids = [i for content in [*originals.values(), *raw_files] for i in sample_ids(content)]
next_id = max(used_ids, default=FIRST_SAMPLE_ID - 1) + 1
print("First new show_id:", next_id)

# COMMAND ----------

# DBTITLE 1,Generate the new records
import random
from datetime import datetime, timezone

ratings = ["TV-MA", "TV-14", "TV-PG", "R", "PG-13", "PG", "TV-Y7", "TV-G"]
adjectives = ["Midnight", "Silent", "Golden", "Broken", "Hidden", "Electric", "Distant", "Crimson"]
nouns = ["Harbor", "Kingdom", "Signal", "Garden", "Highway", "Mirror", "Orchestra", "Winter"]
movie_categories = ["International Movies", "Dramas", "Comedies", "Action & Adventure", "Thrillers", "Documentaries"]
tv_categories = ["International TV Shows", "TV Dramas", "TV Comedies", "Crime TV Shows", "Docuseries", "Reality TV"]
countries = ["United States", "India", "United Kingdom", "Canada", "France", "Japan", "Spain", "South Korea"]

now = datetime.now(timezone.utc)
new_rows = {name: [] for name in columns}
for show_id in range(next_id, next_id + num_records):
    is_movie = random.random() < 0.7  # about the same movie/TV mix as the original file
    new_rows["netflix_titles"].append([
        random.randint(70, 180) if is_movie else "",
        "" if is_movie else random.randint(1, 8),
        "Movie" if is_movie else "TV Show",
        f"{random.choice(adjectives)} {random.choice(nouns)} (Sample {show_id})",
        f"{now.month}/{now.day}/{now.year}",
        random.randint(now.year - 10, now.year),
        random.choice(ratings),
        "Generated sample record, not a real Netflix title.",
        show_id,
    ])
    for n in random.sample(range(1, 101), random.randint(2, 5)):
        new_rows["netflix_cast"].append([f"Sample Actor {n}", show_id])
    for category in random.sample(movie_categories if is_movie else tv_categories, random.randint(1, 3)):
        new_rows["netflix_category"].append([category, show_id])
    for country in random.sample(countries, random.randint(1, 2)):
        new_rows["netflix_countries"].append([country, show_id])
    new_rows["netflix_directors"].append([f"Sample Director {random.randint(1, 30)}", show_id])

# COMMAND ----------

# DBTITLE 1,Update the CSV files
def write_bytes(path, content):
    with open(path, "wb") as f:
        f.write(content)
    assert read_bytes(path) == content, f"{path} was not written completely"


def append_rows(name, rows):
    path = f"{volume_path}/{name}.csv"
    backup = f"{backup_path}/{name}.csv"
    original = originals[name]
    if not any(f.name == f"{name}.csv" for f in dbutils.fs.ls(backup_path)):
        write_bytes(backup, original)

    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="\r\n").writerows(rows)  # the source files use Windows line endings
    separator = b"" if original.endswith(b"\n") else b"\r\n"
    # Volumes don't support appending to a file in place, so write the old content plus the new rows
    try:
        write_bytes(path, original + separator + buffer.getvalue().encode("utf-8"))
    except Exception:
        write_bytes(path, original)  # put the previous version back
        raise
    print(f"{name}.csv: added {len(rows)} rows")


# Titles go last (see the order of `columns`), so a run that stops halfway never leaves a title without its lookup rows
for name in columns:
    append_rows(name, new_rows[name])
