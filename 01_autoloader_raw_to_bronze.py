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

# Auto Loader ingests EVERY file in its source folder, so netflix_titles.csv must sit alone in raw/
raw_path = f"{volume_path}/raw"
# Fresh checkpoint for the Unity Catalog table sink; the old netflix_titles checkpoint belongs to the volume-path write
checkpoint_path = f"{volume_path}/checkpoints/netflix_titles_uc"

dbutils.fs.mkdirs(raw_path)
if not any(f.name == "netflix_titles.csv" for f in dbutils.fs.ls(raw_path)):
    dbutils.fs.cp(f"{volume_path}/netflix_titles.csv", f"{raw_path}/netflix_titles.csv")

raw_files = [f.name for f in dbutils.fs.ls(raw_path)]
assert raw_files == ["netflix_titles.csv"], f"raw/ must hold only netflix_titles.csv, found: {raw_files}"

df = spark.readStream\
    .format("cloudFiles")\
    .option("cloudFiles.format", "csv")\
    .option("cloudFiles.schemaLocation", checkpoint_path)\
    .option("header", "true")\
    .load(raw_path)


# COMMAND ----------

# DBTITLE 1,Preview the streaming data
# Streaming display needs its own explicit checkpoint location, separate from the write query's
display(df, checkpointLocation=f"{volume_path}/checkpoints/netflix_titles_display")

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