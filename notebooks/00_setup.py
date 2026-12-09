# Databricks notebook source
# MAGIC %md
# MAGIC # UK Road Safety 2023-2025
# MAGIC **Student:** <Name>, <GH number> - B142 Data Integration
# MAGIC
# MAGIC **Question:** which conditions (time, weather, light, road type, speed limit, driver age) go together with more serious road crashes in Great Britain?
# MAGIC
# MAGIC **Data:** STATS19 road safety data, Department for Transport, Open Government Licence v3.0
# MAGIC
# MAGIC **Steps:** 1 loading, 2 bronze, 3 profiling and cleaning (silver), 4 joins, 5 analysis (gold), 6 optimisation

# COMMAND ----------

CATALOG = "workspace"   # change if your catalog has another name
SCHEMA = "b142_project"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
print("ready:", f"/Volumes/{CATALOG}/{SCHEMA}/raw")
