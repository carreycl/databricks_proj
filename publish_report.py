# Databricks notebook source
# MAGIC %md
# MAGIC Cell 1: read data and Gold table

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("run_date", "2026-12-01")
run_date = dbutils.widgets.get("run_date")

catalog = "workspace"
schema = "delivery_project"

report_df = (
    spark.table(f"{catalog}.{schema}.daily_revenue_by_cuisine")
    .filter(F.col("run_date") == run_date)
    .withColumn("published_at", F.current_timestamp())
)

display(report_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2: Report

# COMMAND ----------

report_table = f"{catalog}.{schema}.daily_report"

if not spark.catalog.tableExists(report_table):
    report_df.write.format("delta").saveAsTable(report_table)
else:
    (
        report_df.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"run_date = '{run_date}'")
        .saveAsTable(report_table)
    )

print(f"Report published successfully for {run_date}")
print(f"Published rows: {report_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3: Validation

# COMMAND ----------

display(
    spark.table(report_table)
    .filter(F.col("run_date") == run_date)
)