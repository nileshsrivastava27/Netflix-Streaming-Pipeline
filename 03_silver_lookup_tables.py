# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Silver Notebook Lookup Tables

# COMMAND ----------

# MAGIC %md
# MAGIC PARAMETERS

# COMMAND ----------

dbutils.widgets.text("sourcefolder","netflix_directors")
dbutils.widgets.text("targetfolder","netflix_directors")

# COMMAND ----------

# MAGIC %md
# MAGIC VARIABLES

# COMMAND ----------

var_src_folder=dbutils.widgets.get("sourcefolder")
var_trg_folder=dbutils.widgets.get("targetfolder")

# COMMAND ----------

# DBTITLE 1,Read bronze lookup table
# Read bronze from the Unity Catalog table (was abfss://bronze@... path)
df = spark.table(f"netflix.streaming_b.{var_src_folder}")

# COMMAND ----------

df.display()

# COMMAND ----------

# DBTITLE 1,Write silver lookup table
# Write silver into the Unity Catalog table (was abfss://silver@... path)
df.write.format("delta")\
    .mode("overwrite")\
        .option("overwriteSchema","true")\
            .saveAsTable(f"netflix.streaming_s.{var_trg_folder}")