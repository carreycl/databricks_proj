# Databricks notebook source
dbutils.widgets.text("run_date", "2026-12-01")
run_date = dbutils.widgets.get("run_date")

catalog = "workspace"
schema = "delivery_project"

base_path = f"/Volumes/{catalog}/{schema}/raw_data"

print(f"run_date: {run_date}")
print(f"base_path: {base_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2: Extract
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

file_path = f"{base_path}/deliveries/deliveries_{run_date}.csv"

delivery_schema = """
    delivery_id STRING,
    order_ts TIMESTAMP,
    delivered_ts TIMESTAMP,
    restaurant_id STRING,
    courier_id STRING,
    city STRING,
    distance_km DOUBLE,
    order_amount DOUBLE,
    tip_amount DOUBLE,
    status STRING
"""

df = (
    spark.read
    .option("header", True)
    .schema(delivery_schema)
    .csv(file_path)
    .withColumn("run_date", F.lit(run_date).cast("date"))
)

print("Source rows:", df.count())
display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3: Load

# COMMAND ----------

bronze_table = f"{catalog}.{schema}.deliveries_bronze"

if not spark.catalog.tableExists(bronze_table):
    df.write.format("delta").saveAsTable(bronze_table)
else:
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"run_date = '{run_date}'")
        .saveAsTable(bronze_table)
    )

print(f"Successfully loaded: {run_date}")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4: Validation

# COMMAND ----------

result = spark.table(bronze_table)

display(
    result.groupBy("run_date")
    .count()
    .orderBy("run_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5: Load restaurants

# COMMAND ----------

restaurants_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(f"{base_path}/restaurants.csv")
)

restaurants_df.printSchema()

(
    restaurants_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(f"{catalog}.{schema}.restaurants")
)

print("Restaurants rows:", restaurants_df.count())
display(restaurants_df.limit(5))