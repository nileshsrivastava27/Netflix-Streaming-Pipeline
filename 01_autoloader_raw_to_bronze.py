# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Incremental Data Loading using AutoLoader

# COMMAND ----------

# DBTITLE 1,Load raw CSV with Auto Loader
volume_path = "/Volumes/netflix/streaming_b/vol_ext_net"

# Auto Loader ingests EVERY file in its source folder, so raw/ must hold only titles files:
# netflix_titles.csv plus the netflix_titles_<timestamp>.csv files that notebook 09 adds
raw_path = f"{volume_path}/raw"
# Fresh checkpoint for the Unity Catalog table sink; the old netflix_titles checkpoint belongs to the volume-path write
checkpoint_path = f"{volume_path}/checkpoints/netflix_titles_uc"

dbutils.fs.mkdirs(raw_path)
if not any(f.name == "netflix_titles.csv" for f in dbutils.fs.ls(raw_path)):
    dbutils.fs.cp(f"{volume_path}/netflix_titles.csv", f"{raw_path}/netflix_titles.csv")

unexpected = [f.name for f in dbutils.fs.ls(raw_path)
              if not (f.name.startswith("netflix_titles") and f.name.endswith(".csv"))]
assert not unexpected, f"raw/ must hold only netflix_titles*.csv files, found: {unexpected}"

df = spark.readStream\
    .format("cloudFiles")\
    .option("cloudFiles.format", "csv")\
    .option("cloudFiles.schemaLocation", checkpoint_path)\
    .option("header", "true")\
    .load(raw_path)


# COMMAND ----------

# DBTITLE 1,Stream bronze write into UC table
# Serverless compute does not support processingTime triggers; AvailableNow ingests all available files in one batch and completes.
# Writes into the Unity Catalog bronze table instead of a volume path
query = df.writeStream\
    .option("checkpointLocation", checkpoint_path)\
        .trigger(availableNow=True)\
            .toTable("netflix.streaming_b.netflix_titles")

query.awaitTermination()  # AvailableNow finishes on its own once the batch is written
print("Streaming query completed into netflix.streaming_b.netflix_titles:", query.id)