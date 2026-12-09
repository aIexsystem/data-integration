# Databricks notebook source
# MAGIC %md
# MAGIC ## 2. Bronze tables
# MAGIC Now I read the files with a schema instead of plain strings.
# MAGIC IDs, LSOA codes, date and time stay as strings, coordinates and adjusted severity are double, everything else is int.
# MAGIC First time I had a lot of bad rows: `collision_ref_no` sometimes has letters (like 340NN0042) and `adjusted_severity` columns are decimals, so I fixed their types.
# MAGIC The columns are not exactly the same in every year, so I build the schema from the header of each file.
# MAGIC Rows that do not fit the schema go to `_corrupt_record`, so I can count them instead of losing them.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "b142_project"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

YEARS = [2023, 2024, 2025]
TABLES = ["collision", "vehicle", "casualty"]

def file_name(table, year):
    return f"dft-road-casualty-statistics-{table}-{year}.csv"

# COMMAND ----------

from functools import reduce
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

STRING_COLS = {"status", "collision_index", "accident_index", "collision_reference", "accident_reference", "collision_ref_no",
               "date", "time", "local_authority_ons_district", "local_authority_highway",
               "local_authority_highway_current", "generic_make_model"}
DOUBLE_COLS = {"longitude", "latitude", "location_easting_osgr", "location_northing_osgr"}

def column_type(name):
    if name in STRING_COLS or name.startswith("lsoa"):
        return StringType()
    if name in DOUBLE_COLS or "adjusted_severity" in name:
        return DoubleType()
    return IntegerType()

def schema_for(path):
    header = spark.read.text(path).first()[0].lstrip("﻿")
    names = [c.strip().strip('"') for c in header.split(",")]
    fields = [StructField(n, column_type(n), True) for n in names]
    fields.append(StructField("_corrupt_record", StringType(), True))
    return StructType(fields)

# COMMAND ----------

def read_bronze(table):
    dfs = []
    for y in YEARS:
        path = f"{VOLUME_PATH}/{file_name(table, y)}"
        df = (spark.read
              .option("header", True)
              .option("mode", "PERMISSIVE")
              .option("columnNameOfCorruptRecord", "_corrupt_record")
              .schema(schema_for(path))
              .csv(path)
              .withColumn("source_file", F.col("_metadata.file_name"))
              .withColumn("ingested_at", F.current_timestamp()))
        dfs.append(df)
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)

# COMMAND ----------

# MAGIC %md
# MAGIC I save the tables first and only then count bad rows.
# MAGIC Spark does not let you filter raw CSV only by `_corrupt_record`, and `.cache()` does not work on serverless, so reading back from Delta is the easy way.

# COMMAND ----------

for t in TABLES:
    (read_bronze(t)
       .write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_{t}"))
    print("saved", f"bronze_{t}")

# COMMAND ----------

for t in TABLES:
    df = spark.table(f"{CATALOG}.{SCHEMA}.bronze_{t}")
    bad = df.filter(F.col("_corrupt_record").isNotNull())
    n_bad = bad.count()
    print(t, df.count(), "rows,", n_bad, "bad rows")
    if n_bad > 0:
        display(bad.select("source_file", "_corrupt_record").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC If there are bad rows, it usually means a column I set as int has text in it. Then I add it to `STRING_COLS` and run again.
# MAGIC I keep `_corrupt_record` in bronze on purpose, in silver I will drop it after checking.

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}"))
spark.table(f"{CATALOG}.{SCHEMA}.bronze_collision").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Why I did it this way:
# MAGIC - a fixed schema is faster than `inferSchema` and the types do not depend on Spark guessing
# MAGIC - bad rows are kept in `_corrupt_record` so nothing disappears without me knowing (I drop it in silver)
# MAGIC - `source_file` and `ingested_at` show where each row came from and when it was loaded
# MAGIC - Delta gives me version history and faster queries for the next steps
