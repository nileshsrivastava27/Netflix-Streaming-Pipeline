# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql.functions import *
from pyspark.sql.types import * 

# COMMAND ----------

# DBTITLE 1,Read bronze titles table
# Read bronze from the Unity Catalog table (was abfss://bronze@... path)
df = spark.table("netflix.streaming_b.netflix_titles")

# COMMAND ----------

# DBTITLE 1,Fill missing durations
# Bronze columns are strings, so fill with string values (integer fills would be silently ignored)
df = df.fillna({"duration_minutes": "0", "duration_seasons": "1"})

# COMMAND ----------

# DBTITLE 1,Cast durations with try_cast
# try_cast returns NULL for the 2 malformed CSV rows (unescaped quotes shifted fields) instead of failing the pipeline
df=df.withColumn("duration_minutes",expr("try_cast(duration_minutes as INT)"))
df=df.withColumn("duration_seasons",expr("try_cast(duration_seasons as INT)"))

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df=df.withColumn("Shorttitle",split(col("title"),":")[0])
df.display()

# COMMAND ----------

df=df.withColumn("rating",split(col('rating'),"-")[0])
df.display()

# COMMAND ----------

df=df.withColumn("type_flag",when(col('type')=='Movie',1)\
    .when(col('type')=='TV Show',2)\
        .otherwise(0))

# COMMAND ----------

from pyspark.sql.window import Window

# COMMAND ----------

df=df.withColumn("duration_ranking",dense_rank().over(Window.orderBy(col("duration_minutes").desc())))
df.display()

# COMMAND ----------

df1=df.groupBy("type").agg(count("*").alias("total_count"))
display(df1)

# COMMAND ----------

# DBTITLE 1,Write silver titles table
# Write silver into the Unity Catalog table (was abfss://silver@... path)
df.write.format("delta")\
    .mode("overwrite")\
        .option("mergeSchema","true")\
            .saveAsTable("netflix.streaming_s.netflix_titles")