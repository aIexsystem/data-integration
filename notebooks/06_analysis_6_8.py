# Databricks notebook source
# MAGIC %md
# MAGIC ## 6. Analysis, questions 6-8
# MAGIC Here I use the joined tables from step 4, so I can look at drivers, vehicles and casualties, not only collisions.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "b142_project"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. Are young or old drivers more often in serious collisions?

# COMMAND ----------

display(spark.sql("""
SELECT CASE
         WHEN age_of_driver < 25 THEN '1. under 25'
         WHEN age_of_driver < 40 THEN '2. 25-39'
         WHEN age_of_driver < 60 THEN '3. 40-59'
         WHEN age_of_driver < 75 THEN '4. 60-74'
         ELSE '5. 75+'
       END AS driver_age,
       COUNT(*) AS vehicles,
       ROUND(100 * AVG(CASE WHEN severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM int_vehicle
WHERE age_of_driver IS NOT NULL
GROUP BY 1
ORDER BY 1
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC Under 17 is in the first group too, these are mostly cyclists and riders.
# MAGIC
# MAGIC **Answer:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Which road users get hurt worst: drivers, passengers or pedestrians?
# MAGIC Here one row is one casualty, and I use the casualty's own severity.

# COMMAND ----------

display(spark.sql("""
SELECT casualty_class_label AS road_user,
       vehicle_type_label AS vehicle,
       COUNT(*) AS casualties,
       ROUND(100 * AVG(CASE WHEN casualty_severity IN (1, 2) THEN 1 ELSE 0 END), 2) AS ksi_pct
FROM int_casualty
GROUP BY casualty_class_label, vehicle_type_label
HAVING COUNT(*) >= 100
ORDER BY ksi_pct DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC For pedestrians the vehicle is the one that hit them.
# MAGIC
# MAGIC **Answer:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. How do collisions change from month to month?
# MAGIC I use a window function (`LAG`) to compare each month with the month before.

# COMMAND ----------

display(spark.sql("""
WITH monthly AS (
  SELECT year, month, COUNT(*) AS collisions
  FROM silver_collision
  GROUP BY year, month
)
SELECT year, month, collisions,
       LAG(collisions) OVER (ORDER BY year, month) AS prev_month,
       ROUND(100 * (collisions - LAG(collisions) OVER (ORDER BY year, month))
             / LAG(collisions) OVER (ORDER BY year, month), 1) AS change_pct,
       RANK() OVER (PARTITION BY year ORDER BY collisions DESC) AS rank_in_year
FROM monthly
ORDER BY year, month
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer:**
