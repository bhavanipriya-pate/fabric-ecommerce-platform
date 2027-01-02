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

# Files in a NON-default lakehouse are read by their full OneLake path
base = "abfss://ecom-dev@onelake.dfs.fabric.microsoft.com/lh_bronze.Lakehouse/Files/partner_api/products"

pages = spark.read.json(base)        # load_date=... folders become a load_date column
print("snapshots:", [r.load_date for r in pages.select("load_date").distinct().orderBy("load_date").collect()])

latest = pages.agg(F.max("load_date")).first()[0]
latest_pages = pages.filter(F.col("load_date") == latest)

raw = latest_pages.select(F.explode("products").alias("p"), "load_date")

print("latest snapshot :", latest)
print("pages           :", latest_pages.count())
print("products        :", raw.count())
print("distinct ids    :", raw.select("p.id").distinct().count())
raw.select("p.*").printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

p = raw.select("p.*", "load_date")

# ---- Products: one row per product. Structs become columns, unneeded fields are left out
products_all = p.select(
    F.col("id").alias("partner_product_id"),
    F.trim("title").alias("title"),
    F.initcap(F.trim("category")).alias("category"),
    F.trim("brand").alias("brand"),
    F.col("price").cast("decimal(10,2)").alias("price"),
    F.col("discountPercentage").cast("decimal(5,2)").alias("discount_pct"),
    F.col("rating").cast("decimal(3,2)").alias("rating"),
    F.col("stock").cast("int").alias("stock"),
    F.col("sku"),
    F.col("availabilityStatus").alias("availability_status"),
    F.col("dimensions.width").alias("width"),
    F.col("dimensions.height").alias("height"),
    F.col("dimensions.depth").alias("depth"),
    F.concat_ws(",", "tags").alias("tags"),
    F.to_timestamp("meta.createdAt").alias("partner_created_at"),
    F.to_timestamp("meta.updatedAt").alias("partner_updated_at"),
    F.col("load_date").alias("snapshot_date"))

reasons = F.concat_ws(",",
    F.when(F.col("price").isNull() | (F.col("price") <= 0), F.lit("invalid_price")),
    F.when(F.col("title").isNull() | (F.col("title") == ""), F.lit("missing_title")))

products_all = products_all.withColumn("reason", reasons)
partner_quarantine = products_all.filter("reason <> ''").withColumn("quarantined_at", F.current_timestamp())
partner_products = (products_all.filter("reason = ''").drop("reason")
    .withColumn("_source", F.lit("lh_bronze Files/partner_api/products"))
    .withColumn("_silver_loaded_at", F.current_timestamp()))

# ---- Reviews: one row per review. The email is hashed, the name is not selected at all
reviews = (p.select(F.col("id").alias("partner_product_id"),
                    F.posexplode("reviews").alias("review_pos", "r"))
    .select("partner_product_id",
            (F.col("review_pos") + 1).alias("review_number"),
            F.col("r.rating").cast("int").alias("rating"),
            F.col("r.comment").alias("comment"),
            F.to_timestamp("r.date").alias("review_date"),
            F.sha2(F.lower(F.trim("r.reviewerEmail")), 256).alias("reviewer_hash"))
    .withColumn("_silver_loaded_at", F.current_timestamp()))

assert not any("email" in c.lower() or "name" in c.lower() for c in reviews.columns), "Personal data leaked into reviews"

print("products        :", partner_products.count())
print("quarantined     :", partner_quarantine.count())
print("reviews         :", reviews.count())
print("unique reviewers:", reviews.select("reviewer_hash").distinct().count())
partner_products.select("partner_product_id", "title", "category", "brand", "price", "rating").orderBy("partner_product_id").show(5, truncate=False)
reviews.orderBy("partner_product_id", "review_number").show(5, truncate=40)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS partner_api")

# Reconcile against the source snapshot before writing
expected_reviews = raw.select(F.size("p.reviews").alias("n")).agg(F.sum("n")).first()[0]
assert partner_products.count() + partner_quarantine.count() == raw.count(), "Products reconciliation failed"
assert reviews.count() == expected_reviews, "Reviews reconciliation failed"

for df, name in [(partner_products,   "partner_api.products"),
                 (partner_quarantine, "partner_api.products_quarantine"),
                 (reviews,            "partner_api.product_reviews")]:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:35} {spark.read.table('lh_silver.' + name).count()} rows")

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
