# Databricks notebook source
# MAGIC %md
# MAGIC ## 3. Profiling and cleaning (silver)
# MAGIC First I look at the bronze tables more closely: duplicates, date range, value ranges.
# MAGIC Then I clean them and save as silver tables.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "b142_project"

def tbl(name):
    return f"{CATALOG}.{SCHEMA}.{name}"

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
from pyspark.sql.window import Window

collision = spark.table(tbl("bronze_collision"))
vehicle = spark.table(tbl("bronze_vehicle"))
casualty = spark.table(tbl("bronze_casualty"))

KEY = "collision_index" if "collision_index" in collision.columns else "accident_index"

# keys for each table: one row should be one crash / one vehicle / one person
KEYS = {
    "collision": [KEY],
    "vehicle": [KEY, "vehicle_reference"],
    "casualty": [KEY, "vehicle_reference", "casualty_reference"],
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Profiling

# COMMAND ----------

# duplicates: full copies of a row, and rows that repeat only the key
for name, df in [("collision", collision), ("vehicle", vehicle), ("casualty", casualty)]:
    data_cols = [c for c in df.columns if c not in ("source_file", "ingested_at")]
    total = df.count()
    full_dups = total - df.select(data_cols).distinct().count()
    key_dups = total - df.select(KEYS[name]).distinct().count()
    print(name, total, "rows, full duplicates:", full_dups, ", key duplicates:", key_dups)

# COMMAND ----------

# date range, dates that could not be parsed
dates = collision.withColumn("d", F.expr("try_to_date(date, 'dd/MM/yyyy')"))
display(dates.agg(
    F.min("d").alias("first_date"),
    F.max("d").alias("last_date"),
    F.sum(F.when(F.col("d").isNull(), 1).otherwise(0)).alias("bad_dates"),
))

# COMMAND ----------

# min / max / mean of some numeric columns
num_cols = [c for c in ["speed_limit", "number_of_vehicles", "number_of_casualties", "latitude", "longitude"]
            if c in collision.columns]
display(collision.select(num_cols).summary("count", "min", "max", "mean"))

age_cols = [c for c in ["age_of_driver", "engine_capacity_cc"] if c in vehicle.columns]
if age_cols:
    display(vehicle.select(age_cols).summary("count", "min", "max", "mean"))
if "age_of_casualty" in casualty.columns:
    display(casualty.select("age_of_casualty").summary("count", "min", "max", "mean"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning rules
# MAGIC 1. `-1` means "missing" in STATS19, so in all code columns I change it to null. Keys and counts are not touched.
# MAGIC 2. `date` + `time` become a real date, a timestamp and an hour column. Also year, month and weekday for analysis later.
# MAGIC 3. Speed limit should be 20, 30, 40, 50, 60 or 70. Anything else becomes null.
# MAGIC 4. Ages below 0 or above 100 become null.
# MAGIC 5. Duplicates by key are removed, the row from the latest file is kept.
# MAGIC 6. Technical columns (`source_file`, `ingested_at`, `_corrupt_record`) are dropped, they stay in bronze.
# MAGIC
# MAGIC Codes like 9 or 99 ("unknown") are left as they are, they will get labels from the lookup in step 4.

# COMMAND ----------

KEEP_AS_IS = {"vehicle_reference", "casualty_reference", "collision_year", "accident_year",
              "number_of_vehicles", "number_of_casualties"}

def minus_one_to_null(df):
    for f in df.schema.fields:
        if isinstance(f.dataType, IntegerType) and f.name not in KEEP_AS_IS:
            df = df.withColumn(f.name, F.when(F.col(f.name) == -1, None).otherwise(F.col(f.name)))
    return df

def drop_key_duplicates(df, keys):
    w = Window.partitionBy(*keys).orderBy(F.col("source_file").desc())
    return df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

def bad_age_to_null(df, col):
    if col in df.columns:
        df = df.withColumn(col, F.when(F.col(col).between(0, 100), F.col(col)))
    return df

# COMMAND ----------

collision_silver = drop_key_duplicates(minus_one_to_null(collision), KEYS["collision"])
collision_silver = (collision_silver
    .withColumn("collision_date", F.expr("try_to_date(date, 'dd/MM/yyyy')"))
    .withColumn("collision_ts", F.expr("try_to_timestamp(concat_ws(' ', date, time), 'dd/MM/yyyy HH:mm')"))
    .withColumn("hour", F.hour("collision_ts"))
    .withColumn("year", F.year("collision_date"))
    .withColumn("month", F.month("collision_date"))
    .withColumn("weekday", F.date_format("collision_date", "E"))
    .withColumn("speed_limit", F.when(F.col("speed_limit").isin(20, 30, 40, 50, 60, 70), F.col("speed_limit")))
    .drop("date", "time", "source_file", "ingested_at", "_corrupt_record"))

vehicle_silver = drop_key_duplicates(minus_one_to_null(vehicle), KEYS["vehicle"])
vehicle_silver = bad_age_to_null(vehicle_silver, "age_of_driver").drop("source_file", "ingested_at", "_corrupt_record")

casualty_silver = drop_key_duplicates(minus_one_to_null(casualty), KEYS["casualty"])
casualty_silver = bad_age_to_null(casualty_silver, "age_of_casualty").drop("source_file", "ingested_at", "_corrupt_record")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checks before saving

# COMMAND ----------

before_after = [
    ("collision", collision.count(), collision_silver.count()),
    ("vehicle", vehicle.count(), vehicle_silver.count()),
    ("casualty", casualty.count(), casualty_silver.count()),
]
display(spark.createDataFrame(before_after, "table string, bronze_rows long, silver_rows long"))

# keys must be unique now
for name, df in [("collision", collision_silver), ("vehicle", vehicle_silver), ("casualty", casualty_silver)]:
    assert df.count() == df.select(KEYS[name]).distinct().count(), f"{name}: key is not unique"

# vehicles and casualties that have no collision (will matter for the joins)
print("vehicles without a collision:", vehicle_silver.join(collision_silver, KEY, "left_anti").count())
print("casualties without a collision:", casualty_silver.join(collision_silver, KEY, "left_anti").count())

# COMMAND ----------

display(collision_silver.select("collision_date", "hour", "year", "month", "weekday", "speed_limit").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Save silver tables

# COMMAND ----------

for name, df in [("collision", collision_silver), ("vehicle", vehicle_silver), ("casualty", casualty_silver)]:
    (df.write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(tbl(f"silver_{name}")))
    print("saved", f"silver_{name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notes
# MAGIC - how many duplicates there were:
# MAGIC - date range and bad dates:
# MAGIC - which columns had a lot of -1:
# MAGIC - rows without a matching collision:
