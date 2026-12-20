# Databricks notebook source
# MAGIC %md
# MAGIC Cell 1: Receive parameters: Task Values from quality_check

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("run_date", "2026-12-01")
dbutils.widgets.text("bronze_count", "")
dbutils.widgets.text("silver_count", "")
dbutils.widgets.text("dropped_rate", "")

run_date = dbutils.widgets.get("run_date")
bronze_count = int(dbutils.widgets.get("bronze_count"))
silver_count = int(dbutils.widgets.get("silver_count"))
dropped_rate = float(dbutils.widgets.get("dropped_rate"))

dropped_count = bronze_count - silver_count

catalog = "workspace"
schema = "delivery_project"

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2: Generate Alert Records

# COMMAND ----------

alert_message = (
    f"Data quality check failed for {run_date}. "
    f"Drop rate: {dropped_rate:.2%}."
)

alert_df = spark.createDataFrame(
    [
        (
            run_date,
            bronze_count,
            silver_count,
            dropped_count,
            dropped_rate,
            "FAIL",
            alert_message
        )
    ],
    """
    run_date STRING,
    bronze_count LONG,
    silver_count LONG,
    dropped_count LONG,
    dropped_rate DOUBLE,
    quality_status STRING,
    alert_message STRING
    """
)

alert_df = (
    alert_df
    .withColumn("run_date", F.col("run_date").cast("date"))
    .withColumn("alert_at", F.current_timestamp())
)

display(alert_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3: Save Alert

# COMMAND ----------

alert_table = f"{catalog}.{schema}.quality_alerts"

(
    alert_df.write
    .format("delta")
    .mode("append")     #append mode: add new records to the table
    .saveAsTable(alert_table)
)

print("Quality alert recorded successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4: Raise Error

# COMMAND ----------

raise RuntimeError(alert_message)