# Databricks notebook source
# MAGIC %md
# MAGIC ## 7. Analysis, questions 9-10 and charts

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "b142_project"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

cols = spark.table("silver_collision").columns
SEV = [c for c in ["collision_severity", "legacy_collision_severity", "accident_severity"] if c in cols][0]

# same view as in step 5
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW collisions AS
SELECT c.*,
       c.{SEV} AS severity,
       l.label AS light_label,
       w.label AS weather_label,
       r.label AS road_type_label,
       u.label AS area_label
FROM silver_collision c
LEFT JOIN lookup_codes l ON l.field = 'light_conditions' AND l.code = c.light_conditions
LEFT JOIN lookup_codes w ON w.field = 'weather_conditions' AND w.code = c.weather_conditions
LEFT JOIN lookup_codes r ON r.field = 'road_type' AND r.code = c.road_type
LEFT JOIN lookup_codes u ON u.field = 'urban_or_rural_area' AND u.code = c.urban_or_rural_area
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. Which road type is the most dangerous in each kind of weather?
# MAGIC A pivot table: road types in rows, weather in columns, KSI % in the cells.

# COMMAND ----------

display(spark.sql("""
SELECT * FROM (
  SELECT road_type_label,
         weather_label,
         CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END AS ksi
  FROM collisions
  WHERE weather_label IN ('Fine', 'Raining', 'Snowing', 'Fog or mist')
)
PIVOT (
  ROUND(100 * AVG(ksi), 1)
  FOR weather_label IN ('Fine', 'Raining', 'Snowing', 'Fog or mist')
)
ORDER BY road_type_label
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10. Urban vs rural, with totals
# MAGIC `ROLLUP` adds subtotal rows for each area and a grand total (the rows with null).

# COMMAND ----------

display(spark.sql("""
SELECT area_label,
       light_label,
       COUNT(*) AS collisions,
       ROUND(100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM collisions
WHERE area_label IN ('Urban', 'Rural')
GROUP BY ROLLUP (area_label, light_label)
ORDER BY area_label NULLS LAST, light_label NULLS LAST
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Charts
# MAGIC The results are small after grouping, so I turn them into pandas and plot with matplotlib.

# COMMAND ----------

import matplotlib.pyplot as plt

by_hour = spark.sql("""
SELECT hour, COUNT(*) AS collisions,
       100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END) AS ksi_pct
FROM collisions WHERE hour IS NOT NULL
GROUP BY hour ORDER BY hour
""").toPandas()

fig, ax1 = plt.subplots(figsize=(10, 4))
ax1.bar(by_hour["hour"], by_hour["collisions"], color="lightgray")
ax1.set_xlabel("hour of day")
ax1.set_ylabel("collisions")
ax2 = ax1.twinx()
ax2.plot(by_hour["hour"], by_hour["ksi_pct"], color="red", marker="o")
ax2.set_ylabel("KSI %")
plt.title("Collisions and KSI % by hour")
plt.show()

# COMMAND ----------

by_light = spark.sql("""
SELECT light_label, 100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END) AS ksi_pct
FROM collisions WHERE light_label IS NOT NULL
GROUP BY light_label ORDER BY ksi_pct
""").toPandas()

plt.figure(figsize=(8, 4))
plt.barh(by_light["light_label"], by_light["ksi_pct"])
plt.xlabel("KSI %")
plt.title("KSI % by light conditions")
plt.show()

# COMMAND ----------

by_speed = spark.sql("""
SELECT speed_limit, area_label, 100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END) AS ksi_pct
FROM collisions
WHERE speed_limit IS NOT NULL AND area_label IN ('Urban', 'Rural')
GROUP BY speed_limit, area_label
""").toPandas().pivot(index="speed_limit", columns="area_label", values="ksi_pct")

by_speed.plot(kind="bar", figsize=(8, 4))
plt.ylabel("KSI %")
plt.xlabel("speed limit (mph)")
plt.title("KSI % by speed limit, urban vs rural")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **What the charts show:**
