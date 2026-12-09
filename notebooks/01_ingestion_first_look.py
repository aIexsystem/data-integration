# Databricks notebook source
# MAGIC %md
# MAGIC ## 1. Loading the data and first look
# MAGIC Data: STATS19 road safety data from gov.uk, years 2023-2025.
# MAGIC There are 3 tables: collision (one row per crash), vehicle (one row per vehicle) and casualty (one row per injured person).
# MAGIC They are linked by `collision_index`.
# MAGIC
# MAGIC Here I read everything as strings, just to see what is in the files. Proper types come in step 2.

# COMMAND ----------

CATALOG = "workspace"   # change if your catalog has another name
SCHEMA = "b142_project"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

YEARS = [2023, 2024, 2025]
TABLES = ["collision", "vehicle", "casualty"]
BASE_URL = "https://data.dft.gov.uk/road-accidents-safety-data"

def file_name(table, year):
    return f"dft-road-casualty-statistics-{table}-{year}.csv"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Download the CSV files into the volume
# MAGIC If this does not work (no internet on the cluster), download the files by hand and upload them to the `raw` volume.

# COMMAND ----------

import os, shutil, urllib.request

for t in TABLES:
    for y in YEARS:
        name = file_name(t, y)
        dest = f"{VOLUME_PATH}/{name}"
        if os.path.exists(dest):
            print("already there:", name)
            continue
        urllib.request.urlretrieve(f"{BASE_URL}/{name}", f"/tmp/{name}")
        shutil.copyfile(f"/tmp/{name}", dest)
        print("downloaded:", name)

# COMMAND ----------

display(dbutils.fs.ls(VOLUME_PATH))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read all years of each table
# MAGIC I read every year separately and join them with `unionByName`, because the columns can be a bit different between years.

# COMMAND ----------

from functools import reduce
from pyspark.sql import functions as F

def read_raw(table):
    dfs = []
    for y in YEARS:
        df = spark.read.option("header", True).csv(f"{VOLUME_PATH}/{file_name(table, y)}")
        dfs.append(df.withColumn("source_year", F.lit(y)))

    first_cols = set(dfs[0].columns)
    for y, df in zip(YEARS[1:], dfs[1:]):
        if set(df.columns) != first_cols:
            print(table, y, "new:", set(df.columns) - first_cols, "missing:", first_cols - set(df.columns))

    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)

collision_raw = read_raw("collision")
vehicle_raw = read_raw("vehicle")
casualty_raw = read_raw("casualty")

# COMMAND ----------

for name, df in [("collision", collision_raw), ("vehicle", vehicle_raw), ("casualty", casualty_raw)]:
    print(name, df.count(), "rows,", len(df.columns), "columns")

# COMMAND ----------

# rows per year in each table
display(
    collision_raw.groupBy("source_year").count().withColumnRenamed("count", "collisions")
    .join(vehicle_raw.groupBy("source_year").count().withColumnRenamed("count", "vehicles"), "source_year")
    .join(casualty_raw.groupBy("source_year").count().withColumnRenamed("count", "casualties"), "source_year")
    .orderBy("source_year")
)

# COMMAND ----------

collision_raw.printSchema()
display(collision_raw.limit(5))
display(vehicle_raw.limit(5))
display(casualty_raw.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing values
# MAGIC In STATS19 a missing value is often written as `-1` instead of an empty cell, so I count both.

# COMMAND ----------

def missing_report(df):
    cols = [c for c in df.columns if c != "source_year"]
    total = df.count()
    row = df.agg(
        *[F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c + "__null") for c in cols],
        *[F.sum(F.when(F.trim(F.col(c)) == "-1", 1).otherwise(0)).alias(c + "__minus1") for c in cols],
    ).first()
    result = [(c, row[c + "__null"], row[c + "__minus1"],
               round(100 * (row[c + "__null"] + row[c + "__minus1"]) / total, 2)) for c in cols]
    return spark.createDataFrame(result, "column string, nulls long, minus_one long, pct_missing double") \
        .orderBy(F.desc("pct_missing"))

display(missing_report(collision_raw))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Can the tables be joined?
# MAGIC Check that `collision_index` is unique in the collision table, and that every vehicle and casualty has a matching collision.

# COMMAND ----------

KEY = "collision_index" if "collision_index" in collision_raw.columns else "accident_index"

total = collision_raw.count()
unique_keys = collision_raw.select(KEY).distinct().count()
print("collisions:", total, "unique keys:", unique_keys, "duplicates:", total - unique_keys)

print("vehicles without a collision:", vehicle_raw.join(collision_raw.select(KEY), KEY, "left_anti").count())
print("casualties without a collision:", casualty_raw.join(collision_raw.select(KEY), KEY, "left_anti").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notes
# MAGIC - rows per table and year:
# MAGIC - columns with the most missing values:
# MAGIC - is the key unique, any rows without a match:
# MAGIC - what I need to clean later:
