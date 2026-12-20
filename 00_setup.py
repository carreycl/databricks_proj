# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.delivery_project;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.delivery_project.raw_data;

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/delivery_project/raw_data/deliveries"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT run_date, COUNT(*) AS silver_count
# MAGIC FROM workspace.delivery_project.deliveries_silver
# MAGIC GROUP BY run_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH bronze AS (
# MAGIC     SELECT run_date, COUNT(*) AS bronze_count
# MAGIC     FROM workspace.delivery_project.deliveries_bronze
# MAGIC     GROUP BY run_date
# MAGIC ),
# MAGIC silver AS (
# MAGIC     SELECT run_date, COUNT(*) AS silver_count
# MAGIC     FROM workspace.delivery_project.deliveries_silver
# MAGIC     GROUP BY run_date
# MAGIC )
# MAGIC SELECT
# MAGIC     b.run_date,
# MAGIC     b.bronze_count,
# MAGIC     COALESCE(s.silver_count, 0) AS silver_count,
# MAGIC     b.bronze_count - COALESCE(s.silver_count, 0) AS dropped_count,
# MAGIC     ROUND(
# MAGIC         100.0 * (b.bronze_count - COALESCE(s.silver_count, 0))
# MAGIC         / b.bronze_count, 2
# MAGIC     ) AS dropped_pct
# MAGIC FROM bronze b
# MAGIC LEFT JOIN silver s ON b.run_date = s.run_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.delivery_project.daily_revenue_by_cuisine
# MAGIC ORDER BY run_date, total_revenue DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Check raw CSV for the dirty value
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

bronze_schema = spark.table(
    "workspace.delivery_project.deliveries_bronze"
).schema

raw_schema = StructType([
    field for field in bronze_schema
    if field.name != "run_date"
])

all_data = (
    spark.read
    .option("header", True)
    .schema(raw_schema)
    .csv("/Volumes/workspace/delivery_project/raw_data/deliveries/*.csv")
    .select(
        "*",
        F.col("_metadata.file_name").alias("file_name")
    )
)

invalid = (
    F.col("order_amount").isNull()
    | (F.col("order_amount") <= 0)
    | F.col("courier_id").isNull()
)

display(
    all_data.groupBy("file_name")
    .agg(
        F.count("*").alias("total_rows"),
        F.sum(F.when(invalid, 1).otherwise(0)).alias("invalid_rows")
    )
    .withColumn(
        "drop_pct",
        F.round(F.col("invalid_rows") / F.col("total_rows") * 100, 2)
    )
    .orderBy(F.desc("drop_pct"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC 2026-12-05: highest drop_pct=7.79 -> dirty date: 2026-12-05

# COMMAND ----------

# MAGIC %md
# MAGIC Final Check
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC `daily_report`

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT run_date, COUNT(*) AS report_rows
# MAGIC FROM workspace.delivery_project.daily_report
# MAGIC GROUP BY run_date;

# COMMAND ----------

# MAGIC %md
# MAGIC `quality_alerts`

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.delivery_project.quality_alerts
# MAGIC ORDER BY alert_at DESC;