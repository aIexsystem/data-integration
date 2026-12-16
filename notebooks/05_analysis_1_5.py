# Databricks notebook source
# MAGIC %md
# MAGIC ## 5. Analysis, questions 1-5
# MAGIC For most questions I look at the share of collisions that were **fatal or serious** (KSI, "killed or seriously injured").
# MAGIC Just counting collisions is not enough, because there are simply more crashes where there is more traffic.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "b142_project"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

cols = spark.table("silver_collision").columns
SEV = [c for c in ["collision_severity", "legacy_collision_severity", "accident_severity"] if c in cols][0]

# collisions with readable labels, used in all questions below
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW collisions AS
SELECT c.*,
       c.{SEV} AS severity,
       s.label AS severity_label,
       l.label AS light_label,
       w.label AS weather_label,
       r.label AS road_type_label,
       u.label AS area_label
FROM silver_collision c
LEFT JOIN lookup_codes s ON s.field = 'severity' AND s.code = c.{SEV}
LEFT JOIN lookup_codes l ON l.field = 'light_conditions' AND l.code = c.light_conditions
LEFT JOIN lookup_codes w ON w.field = 'weather_conditions' AND w.code = c.weather_conditions
LEFT JOIN lookup_codes r ON r.field = 'road_type' AND r.code = c.road_type
LEFT JOIN lookup_codes u ON u.field = 'urban_or_rural_area' AND u.code = c.urban_or_rural_area
""")

print(spark.table("collisions").count(), "collisions")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. How many collisions per year, and how serious were they?

# COMMAND ----------

display(spark.sql("""
SELECT year,
       COUNT(*) AS collisions,
       SUM(CASE WHEN severity = 1 THEN 1 ELSE 0 END) AS fatal,
       SUM(CASE WHEN severity = 2 THEN 1 ELSE 0 END) AS serious,
       SUM(CASE WHEN severity = 3 THEN 1 ELSE 0 END) AS slight,
       ROUND(100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM collisions
GROUP BY year
ORDER BY year
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer:** (write after running)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. At what time of day do collisions happen, and when are they most serious?

# COMMAND ----------

display(spark.sql("""
SELECT hour,
       COUNT(*) AS collisions,
       ROUND(100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM collisions
WHERE hour IS NOT NULL
GROUP BY hour
ORDER BY hour
"""))

# COMMAND ----------

# same thing by day of the week
display(spark.sql("""
SELECT weekday,
       COUNT(*) AS collisions,
       ROUND(100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM collisions
WHERE weekday IS NOT NULL
GROUP BY weekday
ORDER BY collisions DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Are collisions in the dark more serious than in daylight?

# COMMAND ----------

display(spark.sql("""
SELECT light_label,
       COUNT(*) AS collisions,
       ROUND(100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM collisions
WHERE light_label IS NOT NULL
GROUP BY light_label
ORDER BY ksi_pct DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Does bad weather make collisions more serious?

# COMMAND ----------

display(spark.sql("""
SELECT weather_label,
       COUNT(*) AS collisions,
       ROUND(100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM collisions
WHERE weather_label IS NOT NULL
GROUP BY weather_label
HAVING COUNT(*) >= 100
ORDER BY ksi_pct DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC I only keep groups with at least 100 collisions, because a percentage from a few rows says nothing.
# MAGIC
# MAGIC **Answer:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. How does the speed limit affect severity, in urban and rural areas?

# COMMAND ----------

display(spark.sql("""
SELECT speed_limit,
       area_label,
       COUNT(*) AS collisions,
       ROUND(100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM collisions
WHERE speed_limit IS NOT NULL AND area_label IN ('Urban', 'Rural')
GROUP BY speed_limit, area_label
ORDER BY speed_limit, area_label
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer:**
