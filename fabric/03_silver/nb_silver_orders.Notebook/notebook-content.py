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

orders_bronze = spark.read.table("lh_bronze.sql_shop.orders")

latest_first = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())

orders = (orders_bronze
    .dropDuplicates(["order_id", "updated_at"])
    .withColumn("status",         F.lower(F.trim("status")))
    .withColumn("payment_method", F.lower(F.trim("payment_method")))
    .withColumn("rn", F.row_number().over(latest_first))
    .filter("rn = 1").drop("rn")                      # keep only the latest version
    .withColumn("_source", F.lit("lh_bronze.sql_shop.orders"))
    .withColumn("_silver_loaded_at", F.current_timestamp()))

print("bronze rows  :", orders_bronze.count())
print("silver rows  :", orders.count())
print("distinct ids :", orders.select("order_id").distinct().count())
orders.filter("order_id = 10").select("order_id", "status", "updated_at").show()
orders.groupBy("status").count().orderBy("status").show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Existence check: compare with ALL customers in bronze (not silver, see below)
known_customers = spark.read.table("lh_bronze.sql_shop.customers").select("customer_id").distinct()

orders_orphans = (orders.join(known_customers, "customer_id", "left_anti")    # no matching customer
    .withColumn("reason", F.lit("unknown_customer"))
    .withColumn("quarantined_at", F.current_timestamp()))

orders_good = orders.join(known_customers, "customer_id", "left_semi")       # has a matching customer

print("good orders   :", orders_good.count())
print("orphan orders :", orders_orphans.count())
print("orders of customers 17/133:", orders_good.filter("customer_id IN (17, 133)").count())

assert orders_good.count() + orders_orphans.count() == orders.count(), "Orders reconciliation failed"

(orders_good.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("sql_shop.orders"))
(orders_orphans.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("sql_shop.orders_quarantine"))

print("written:", spark.read.table("lh_silver.sql_shop.orders").count(), "orders,",
      spark.read.table("lh_silver.sql_shop.orders_quarantine").count(), "quarantined")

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
