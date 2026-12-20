# Databricks notebook source
# MAGIC %md
# MAGIC Cell 1: read Job Parameter

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("run_date", "2026-12-01")
run_date = dbutils.widgets.get("run_date")

catalog = "workspace"
schema = "delivery_project"

print(f"Checking data quality for: {run_date}")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2: count #row and dropped rate
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Don't add up all failed Expectations, because one failed row may cause multiple fails. Just compare Bronze row numbers with Silver row numbers. 

# COMMAND ----------

bronze_count = (
    spark.table(f"{catalog}.{schema}.deliveries_bronze")
    .filter(F.col("run_date") == run_date)
    .count()
)

silver_count = (
    spark.table(f"{catalog}.{schema}.deliveries_silver")
    .filter(F.col("run_date") == run_date)
    .count()
)

dropped_count = bronze_count - silver_count

if bronze_count > 0:
    dropped_rate = dropped_count / bronze_count
else:
    dropped_rate = 1.0

print(f"Bronze rows: {bronze_count}")
print(f"Silver rows: {silver_count}")
print(f"Dropped rows: {dropped_count}")
print(f"Dropped rate: {dropped_rate:.2%}")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3: PASS/FAIL

# COMMAND ----------

threshold = 0.05

if bronze_count > 0 and 0 <= dropped_rate < threshold:
    quality_status = "PASS"
else:
    quality_status = "FAIL"

print(f"Threshold: {threshold:.0%}")
print(f"Quality status: {quality_status}")

# COMMAND ----------

# MAGIC %md
# MAGIC Add on: if no any Bronze data for that day, return FAIL.

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4: Set Task Values

# COMMAND ----------

dbutils.jobs.taskValues.set(
    key="quality_status",
    value=quality_status
)

dbutils.jobs.taskValues.set(
    key="bronze_count",
    value=bronze_count
)

dbutils.jobs.taskValues.set(
    key="silver_count",
    value=silver_count
)

dbutils.jobs.taskValues.set(
    key="dropped_rate",
    value=dropped_rate
)

# COMMAND ----------

# MAGIC %md
# MAGIC `taskValue` is a method to transofrm data between different Job Tasks in Databricks.
# MAGIC The `If/else` Tasks later on can get directly: `{{tasks.quality_check.values.quality_status}}`