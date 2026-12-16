# Databricks notebook source
# MAGIC %md
# MAGIC ## 8. Optimisation
# MAGIC Here I compare how fast Spark reads the same data from CSV, Parquet and Delta,
# MAGIC try partitioning, look at query plans with `explain()`, use a broadcast join and run `OPTIMIZE` with `ZORDER`.
# MAGIC Times on serverless can change a bit from run to run, so I look at the size of the difference, not exact numbers.

# COMMAND ----------

import time
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "b142_project"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.curated")
OUT = f"/Volumes/{CATALOG}/{SCHEMA}/curated"

def timed(label, fn):
    start = time.time()
    result = fn()
    print(f"{label}: {round(time.time() - start, 2)} s")
    return result

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.1 Save silver collisions as Parquet
# MAGIC The brief asks to save results preferably in Parquet. Delta tables already store data as Parquet files,
# MAGIC but here I also write a plain Parquet copy, once without and once with partitioning by year.

# COMMAND ----------

collision = spark.table("silver_collision")

collision.write.mode("overwrite").parquet(f"{OUT}/collision_parquet")
collision.write.mode("overwrite").partitionBy("year").parquet(f"{OUT}/collision_parquet_by_year")

display(dbutils.fs.ls(f"{OUT}/collision_parquet_by_year"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 CSV vs Parquet vs Delta
# MAGIC Same question on each format: how many serious or fatal collisions were there in 2024.

# COMMAND ----------

# no inferSchema here: on serverless it guesses a TIME type for the `time` column and the notebook can not read the schema back,
# so CSV is read as plain strings and I cast the two columns I need
csv_df = spark.read.option("header", True).csv(f"{RAW}/dft-road-casualty-statistics-collision-*.csv")
sev_csv = [c for c in ["collision_severity", "legacy_collision_severity", "accident_severity"] if c in csv_df.columns][0]
sev = [c for c in ["collision_severity", "legacy_collision_severity", "accident_severity"] if c in collision.columns][0]

timed("CSV (all files, strings)", lambda: csv_df.filter((F.col("collision_year").cast("int") == 2024) & F.col(sev_csv).cast("int").isin(1, 2)).count())

pq = spark.read.parquet(f"{OUT}/collision_parquet")
timed("Parquet", lambda: pq.filter((F.col("year") == 2024) & F.col(sev).isin(1, 2)).count())

pq_part = spark.read.parquet(f"{OUT}/collision_parquet_by_year")
timed("Parquet partitioned by year", lambda: pq_part.filter((F.col("year") == 2024) & F.col(sev).isin(1, 2)).count())

timed("Delta table", lambda: spark.table("silver_collision").filter((F.col("year") == 2024) & F.col(sev).isin(1, 2)).count())

# COMMAND ----------

# file sizes on disk
def folder_bytes(path):
    total = 0
    for f in dbutils.fs.ls(path):
        total += folder_bytes(f.path) if f.isDir() else f.size
    return total

csv_mb = sum(f.size for f in dbutils.fs.ls(RAW) if "collision" in f.name) / 1024 / 1024
print("CSV collision files:", round(csv_mb, 1), "MB")
print("Parquet:", round(folder_bytes(f"{OUT}/collision_parquet") / 1024 / 1024, 1), "MB")

# COMMAND ----------

# MAGIC %md
# MAGIC **What I see:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.3 Partition pruning in the query plan
# MAGIC With the partitioned data the filter on `year` should show up as `PartitionFilters`, so Spark only reads the 2024 folder.

# COMMAND ----------

pq_part.filter(F.col("year") == 2024).select("collision_index").explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.4 Broadcast join
# MAGIC The lookup table is tiny (62 rows), so it is cheaper to send it to every executor than to shuffle the big table.
# MAGIC In the plan this shows up as `BroadcastHashJoin` instead of `SortMergeJoin`.

# COMMAND ----------

lookup = spark.table("lookup_codes").filter(F.col("field") == "weather_conditions") \
    .select(F.col("code").alias("weather_conditions"), F.col("label").alias("weather_label"))

joined = collision.join(F.broadcast(lookup), "weather_conditions", "left")
joined.explain()

timed("join with broadcast", lambda: joined.groupBy("weather_label").count().collect())

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.5 OPTIMIZE and ZORDER on the Delta table
# MAGIC `OPTIMIZE` merges small files into bigger ones, `ZORDER BY` puts rows with close values of a column near each other,
# MAGIC so filters on that column can skip more files. I use `local_authority_ons_district` because it is a common filter.

# COMMAND ----------

display(spark.sql("DESCRIBE DETAIL silver_collision").select("numFiles", "sizeInBytes"))

zcol = "local_authority_ons_district" if "local_authority_ons_district" in collision.columns else "police_force"
display(spark.sql(f"OPTIMIZE silver_collision ZORDER BY ({zcol})"))

display(spark.sql("DESCRIBE DETAIL silver_collision").select("numFiles", "sizeInBytes"))

# COMMAND ----------

# Delta keeps a history of every change
display(spark.sql("DESCRIBE HISTORY silver_collision").select("version", "timestamp", "operation").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.6 Small JSON export
# MAGIC A summary per year saved as JSON (semi-structured), for example for a web dashboard, and read back to check it.

# COMMAND ----------

summary = spark.sql(f"""
SELECT year,
       COUNT(*) AS collisions,
       ROUND(100 * AVG(CASE WHEN {sev} IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct,
       COLLECT_SET(weekday) AS weekdays
FROM silver_collision
GROUP BY year
""")
summary.coalesce(1).write.mode("overwrite").json(f"{OUT}/summary_json")
display(spark.read.json(f"{OUT}/summary_json"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notes
# MAGIC - which format was fastest and how much smaller Parquet is than CSV:
# MAGIC - did partition pruning show up in the plan:
# MAGIC - number of files before and after OPTIMIZE:
