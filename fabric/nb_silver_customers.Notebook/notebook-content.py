# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "324217d5-c932-406b-a0c0-a797812db2c1",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "6f58d435-f3ab-4632-b86e-5e042af54b35",
# META       "known_lakehouses": [
# META         {
# META           "id": "1b0507c9-9d3f-4a3a-8461-4fc81d08af5d"
# META         },
# META         {
# META           "id": "324217d5-c932-406b-a0c0-a797812db2c1"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.read.table("lh_bronze.sql_shop.customers")

print("bronze rows:", bronze.count())
bronze.filter("customer_id IN (5, 17, 133)").orderBy("customer_id", "updated_at").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 1. Remove exact duplicate versions, then standardize text
clean = (bronze
    .dropDuplicates(["customer_id", "updated_at"])
    .withColumn("first_name", F.trim("first_name"))
    .withColumn("last_name",  F.trim("last_name"))
    .withColumn("email",      F.lower(F.trim("email")))
    .withColumn("city",       F.initcap(F.trim("city")))
    .withColumn("country",    F.initcap(F.trim("country"))))

# 2. Split: rows failing the rule go to quarantine, with a reason and a timestamp
is_bad = F.col("city").isNull() | (F.col("city") == "")

quarantine = (clean.filter(is_bad)
    .withColumn("reason", F.lit("missing_city"))
    .withColumn("quarantined_at", F.current_timestamp()))

# 3. Good rows: mark the latest version per customer, add lineage metadata
latest_first = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())

silver = (clean.filter(~is_bad)
    .withColumn("is_current", F.row_number().over(latest_first) == 1)
    .withColumn("_source", F.lit("lh_bronze.sql_shop.customers"))
    .withColumn("_silver_loaded_at", F.current_timestamp()))

print("silver rows       :", silver.count())
print("distinct customers:", silver.select("customer_id").distinct().count())
print("current rows      :", silver.filter("is_current").count())
print("quarantined rows  :", quarantine.count())
silver.filter("customer_id = 5").select("customer_id", "city", "updated_at", "is_current").orderBy("updated_at").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Create the schema in the default lakehouse (lh_silver) if it doesn't exist yet
spark.sql("CREATE SCHEMA IF NOT EXISTS sql_shop")

# Full rebuild: overwrite both tables on every run (idempotent)
(silver.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("sql_shop.customers"))

(quarantine.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("sql_shop.customers_quarantine"))

# Read back from lh_silver and reconcile against bronze
s = spark.read.table("lh_silver.sql_shop.customers")
q = spark.read.table("lh_silver.sql_shop.customers_quarantine")

print("silver:", s.count(), "| quarantine:", q.count(), "| bronze:", bronze.count())
assert s.count() + q.count() == bronze.dropDuplicates(["customer_id", "updated_at"]).count(), \
    "Reconciliation failed: silver + quarantine must equal deduplicated bronze"
print("Reconciliation OK")

q.select("customer_id", "first_name", "last_name", "reason", "quarantined_at").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
