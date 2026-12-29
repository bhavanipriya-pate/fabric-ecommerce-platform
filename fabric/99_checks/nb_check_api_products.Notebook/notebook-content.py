# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1b0507c9-9d3f-4a3a-8461-4fc81d08af5d",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "6f58d435-f3ab-4632-b86e-5e042af54b35",
# META       "known_lakehouses": [
# META         {
# META           "id": "1b0507c9-9d3f-4a3a-8461-4fc81d08af5d"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "558879f1-e0c1-44ea-a8f6-3814bd782282",
# META       "known_warehouses": [
# META         {
# META           "id": "558879f1-e0c1-44ea-a8f6-3814bd782282",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
from pyspark.sql.functions import explode, col

path = "Files/partner_api/products/load_date=2026-12-20/products.json"
pages = spark.read.json(path)
products = pages.select(explode("products").alias("p"))

print("pages (lines in file):", pages.count())
print("products in total    :", products.count())
print("distinct product ids :", products.select("p.id").distinct().count())

pages.select("skip", "limit", "total").show(10)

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
