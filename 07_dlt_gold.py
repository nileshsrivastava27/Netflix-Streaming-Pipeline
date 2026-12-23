# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark import pipelines as dp

# COMMAND ----------

@dp.materialized_view(
    name="gold_netflixdirectors"
)
def myfunc():
    df=spark.read.table("netflix.streaming_s.netflix_directors")
    df=df.filter("show_id IS NOT NULL")
    return df


# COMMAND ----------

@dp.materialized_view(
    name="gold_netflixcast"
)
def myfunc():
    df=spark.read.table("netflix.streaming_s.netflix_cast")
    df=df.filter("show_id IS NOT NULL")
    return df


# COMMAND ----------

@dp.materialized_view(
    name="gold_netflixcountries"
)
def myfunc():
    df=spark.read.table("netflix.streaming_s.netflix_countries")
    df=df.filter("show_id IS NOT NULL")
    return df


# COMMAND ----------

@dp.materialized_view(
    name="gold_netflixcategory"
)
def myfunc():
    df=spark.read.table("netflix.streaming_s.netflix_category")
    df=df.filter("show_id IS NOT NULL")
    return df


# COMMAND ----------

@dp.materialized_view()
def gold_stg_netflixtitles():
    df=spark.read.table("netflix.streaming_s.netflix_titles")
    return df


# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

@dp.materialized_view()
def gold_trns_netflixtitles():
    df=spark.read.table("gold_stg_netflixtitles")
    df=df.withColumn("newflag",lit(1))
    return df

# COMMAND ----------

@dp.materialized_view()
def gold_netflixtitles():
    df=spark.read.table("gold_trns_netflixtitles")
    df=df.filter("newflag IS NOT NULL AND show_id IS NOT NULL")
    return df