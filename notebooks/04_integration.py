# Databricks notebook source
# MAGIC %md
# MAGIC ## 4. Integration: lookup table and joins
# MAGIC In STATS19 most columns are numeric codes (for example weather 2 = raining). I make a small lookup table
# MAGIC with the labels from the DfT data guide, so the results can be read without the guide.
# MAGIC Then I join the three silver tables into two tables for analysis:
# MAGIC - `int_vehicle`: one row per vehicle, with the details of its collision
# MAGIC - `int_casualty`: one row per casualty, with the collision and the vehicle they were in or hit by

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "b142_project"

def tbl(name):
    return f"{CATALOG}.{SCHEMA}.{name}"

from pyspark.sql import functions as F

collision = spark.table(tbl("silver_collision"))
vehicle = spark.table(tbl("silver_vehicle"))
casualty = spark.table(tbl("silver_casualty"))

KEY = "collision_index" if "collision_index" in collision.columns else "accident_index"

# the severity column has a different name in different versions of the files
for c in ["collision_severity", "legacy_collision_severity", "accident_severity"]:
    if c in collision.columns:
        collision = collision.withColumnRenamed(c, "severity")
        break

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lookup table
# MAGIC Codes and labels from the DfT Road Safety Open Data guide. I only took the columns I use in the analysis.
# MAGIC Codes that are not in the table get the label "Other / unknown" later, so no rows are lost.

# COMMAND ----------

severity = {1: "Fatal", 2: "Serious", 3: "Slight"}

codes = {
    "severity": severity,
    "casualty_severity": severity,
    "light_conditions": {1: "Daylight", 4: "Dark - lights lit", 5: "Dark - lights unlit",
                         6: "Dark - no lighting", 7: "Dark - lighting unknown"},
    "weather_conditions": {1: "Fine", 2: "Raining", 3: "Snowing", 4: "Fine + high winds",
                           5: "Raining + high winds", 6: "Snowing + high winds", 7: "Fog or mist",
                           8: "Other", 9: "Unknown"},
    "road_surface_conditions": {1: "Dry", 2: "Wet or damp", 3: "Snow", 4: "Frost or ice",
                                5: "Flood over 3cm", 6: "Oil or diesel", 7: "Mud", 9: "Unknown"},
    "road_type": {1: "Roundabout", 2: "One way street", 3: "Dual carriageway", 6: "Single carriageway",
                  7: "Slip road", 9: "Unknown", 12: "One way street / slip road"},
    "urban_or_rural_area": {1: "Urban", 2: "Rural", 3: "Unallocated"},
    "sex_of_driver": {1: "Male", 2: "Female", 3: "Not known"},
    "sex_of_casualty": {1: "Male", 2: "Female", 9: "Unknown"},
    "casualty_class": {1: "Driver or rider", 2: "Passenger", 3: "Pedestrian"},
}

# vehicle type has a lot of codes, so I group them
vehicle_groups = {
    "Pedal cycle": [1],
    "Motorcycle": [2, 3, 4, 5, 23, 97],
    "Car or taxi": [8, 9],
    "Bus or minibus": [10, 11],
    "Goods vehicle": [19, 20, 21, 98],
}
codes["vehicle_type"] = {code: group for group, lst in vehicle_groups.items() for code in lst}

rows = [(field, code, label) for field, mapping in codes.items() for code, label in mapping.items()]
lookup = spark.createDataFrame(rows, "field string, code int, label string")
lookup.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl("lookup_codes"))
print("lookup rows:", lookup.count())

# COMMAND ----------

def add_labels(df, fields):
    # adds a <field>_label column for every code column that exists in df
    for field in fields:
        if field not in df.columns:
            continue
        lk = (lookup.filter(F.col("field") == field)
              .select(F.col("code").alias(field), F.col("label").alias(field + "_label")))
        df = df.join(F.broadcast(lk), field, "left")
        df = df.withColumn(field + "_label", F.coalesce(F.col(field + "_label"), F.lit("Other / unknown")))
    return df

def drop_shared(right, left, keys):
    # drop columns that are already in the left table, so the join has no duplicate names
    return right.drop(*[c for c in right.columns if c in left.columns and c not in keys])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Join 1: vehicle + collision
# MAGIC Inner join, because a vehicle without a collision can not be analysed. I count how many are dropped.

# COMMAND ----------

collision_l = add_labels(collision, codes.keys())
vehicle_l = add_labels(vehicle, codes.keys())

int_vehicle = drop_shared(vehicle_l, collision_l, [KEY]).join(collision_l, KEY, "inner")

print("vehicles in silver:", vehicle.count())
print("vehicles after join:", int_vehicle.count())
print("dropped (no collision):", vehicle.count() - int_vehicle.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Join 2: casualty + collision + vehicle
# MAGIC Casualty to collision is inner. Casualty to vehicle is left, on `collision_index` + `vehicle_reference`.
# MAGIC Vehicle has a unique key, so this join should not make extra rows. I check that.

# COMMAND ----------

casualty_l = add_labels(casualty, codes.keys())

int_casualty = drop_shared(casualty_l, collision_l, [KEY]).join(collision_l, KEY, "inner")
before = int_casualty.count()

vehicle_cols = drop_shared(vehicle_l, int_casualty, [KEY, "vehicle_reference"])
int_casualty = int_casualty.join(vehicle_cols, [KEY, "vehicle_reference"], "left")
after = int_casualty.count()

print("casualties in silver:", casualty.count())
print("after join with collision:", before)
print("after join with vehicle:", after)
assert before == after, "the vehicle join made extra rows"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Quick check of the result

# COMMAND ----------

# number of vehicles and casualties per collision should match the counts in the collision table
check = (collision.select(KEY, "number_of_vehicles")
         .join(vehicle.groupBy(KEY).count().withColumnRenamed("count", "vehicles_found"), KEY, "left")
         .withColumn("match", F.col("number_of_vehicles") == F.col("vehicles_found")))
display(check.groupBy("match").count())

label_cols = [c for c in int_casualty.columns if c.endswith("_label")]
display(int_casualty.select(KEY, *label_cols).limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Save

# COMMAND ----------

for name, df in [("int_vehicle", int_vehicle), ("int_casualty", int_casualty)]:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl(name))
    print("saved", name)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notes
# MAGIC - how many rows were dropped in the joins and why:
# MAGIC - do the vehicle counts match `number_of_vehicles`:
# MAGIC - anything strange in the labels:
