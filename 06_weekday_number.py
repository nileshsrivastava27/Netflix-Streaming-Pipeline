# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
var=dbutils.jobs.taskValues.get(taskKey="FactTable_RunSchedule",key="weekoutput",debugValue=0)

# COMMAND ----------

print(var)