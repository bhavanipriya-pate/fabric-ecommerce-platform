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
# META           "id": "324217d5-c932-406b-a0c0-a797812db2c1"
# META         },
# META         {
# META           "id": "1b0507c9-9d3f-4a3a-8461-4fc81d08af5d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

products_bronze = spark.read.table("lh_bronze.sql_shop.products")

clean = (products_bronze
    .dropDuplicates(["product_id", "updated_at"])
    .withColumn("product_name", F.trim("product_name"))
    .withColumn("category",     F.initcap(F.trim("category"))))

reasons = F.concat_ws(",",
    F.when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), F.lit("invalid_price")),
    F.when(F.col("product_name").isNull() | (F.col("product_name") == ""), F.lit("missing_name")))

clean = clean.withColumn("reason", reasons)

products_quarantine = (clean.filter("reason <> ''")
    .withColumn("quarantined_at", F.current_timestamp()))

latest_first = Window.partitionBy("product_id").orderBy(F.col("updated_at").desc())

products = (clean.filter("reason = ''").drop("reason")
    .withColumn("is_current", F.row_number().over(latest_first) == 1)
    .withColumn("_source", F.lit("lh_bronze.sql_shop.products"))
    .withColumn("_silver_loaded_at", F.current_timestamp()))

print("bronze rows       :", products_bronze.count())
print("silver rows       :", products.count())
print("distinct products :", products.select("product_id").distinct().count())
print("current rows      :", products.filter("is_current").count())
print("quarantined rows  :", products_quarantine.count())
products.filter("product_id = 7").select("product_id", "product_name", "unit_price", "updated_at", "is_current").orderBy("updated_at").show(truncate=False)
products.groupBy("category").count().orderBy("category").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

assert products.count() + products_quarantine.count() == products_bronze.dropDuplicates(["product_id", "updated_at"]).count(), \
    "Products reconciliation failed"

(products.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("sql_shop.products"))
(products_quarantine.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("sql_shop.products_quarantine"))

print("written:", spark.read.table("lh_silver.sql_shop.products").count(), "product versions,",
      spark.read.table("lh_silver.sql_shop.products_quarantine").count(), "quarantined")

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
