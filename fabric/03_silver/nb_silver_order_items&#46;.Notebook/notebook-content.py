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

from pyspark.sql import functions as F

items_bronze = spark.read.table("lh_bronze.sql_shop.order_items")

known_orders   = spark.read.table("lh_bronze.sql_shop.orders").select("order_id").distinct().withColumn("order_exists", F.lit(True))
known_products = spark.read.table("lh_bronze.sql_shop.products").select("product_id").distinct().withColumn("product_exists", F.lit(True))

items = (items_bronze
    .dropDuplicates(["order_item_id"])
    .join(known_orders,   "order_id",   "left")
    .join(known_products, "product_id", "left"))

# Check ALL rules, and collect every reason that applies (comma-separated)
reasons = F.concat_ws(",",
    F.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("invalid_quantity")),
    F.when(F.col("order_exists").isNull(),   F.lit("unknown_order")),
    F.when(F.col("product_exists").isNull(), F.lit("unknown_product")))

items = items.withColumn("reason", reasons).drop("order_exists", "product_exists")

items_quarantine = (items.filter("reason <> ''")
    .withColumn("quarantined_at", F.current_timestamp()))

items_good = (items.filter("reason = ''").drop("reason")
    .withColumn("line_amount", F.col("quantity") * F.col("unit_price"))
    .withColumn("_source", F.lit("lh_bronze.sql_shop.order_items"))
    .withColumn("_silver_loaded_at", F.current_timestamp()))

print("bronze rows :", items_bronze.count())
print("good rows   :", items_good.count())
print("quarantined :", items_quarantine.count())
items_quarantine.select("order_item_id", "order_id", "product_id", "quantity", "reason").orderBy("order_item_id").show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

assert items_good.count() + items_quarantine.count() == items_bronze.dropDuplicates(["order_item_id"]).count(), \
    "Order items reconciliation failed"

(items_good.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("sql_shop.order_items"))
(items_quarantine.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("sql_shop.order_items_quarantine"))

g = spark.read.table("lh_silver.sql_shop.order_items")
q = spark.read.table("lh_silver.sql_shop.order_items_quarantine")
print("written:", g.count(), "order items,", q.count(), "quarantined")
print("min quantity in silver:", g.agg(F.min("quantity")).first()[0])
print("total revenue (line_amount):", g.agg(F.round(F.sum("line_amount"), 2)).first()[0])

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

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
