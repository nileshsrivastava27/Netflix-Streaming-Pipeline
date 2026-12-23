# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("weekday", "0")
var=int(dbutils.widgets.get("weekday"))
dbutils.jobs.taskValues.set(key="weekoutput",value= var)