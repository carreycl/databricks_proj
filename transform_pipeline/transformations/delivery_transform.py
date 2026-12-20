from pyspark import pipelines as dp
from pyspark.sql import functions as F


# Silver Layer
@dp.materialized_view
@dp.expect_or_drop("valid_order_amount", "order_amount > 0")
@dp.expect_or_drop("valid_courier", "courier_id IS NOT NULL")
@dp.expect("valid_delivery_time", "delivered_ts >= order_ts")
def deliveries_silver():
    return spark.read.table(
        "workspace.delivery_project.deliveries_bronze"
    )


# Gold Layer
@dp.materialized_view
def daily_revenue_by_cuisine():

    deliveries = spark.read.table("deliveries_silver")

    restaurants = spark.read.table(
        "workspace.delivery_project.restaurants"
    )

    return (
        deliveries
        .join(
            restaurants.select("restaurant_id", "cuisine"),
            on="restaurant_id",
            how="left"
        )
        .groupBy("run_date", "cuisine")
        .agg(
            F.count("*").alias("total_orders"),
            F.round(F.sum("order_amount"), 2).alias("total_revenue"),
            F.round(F.avg("order_amount"), 2).alias("avg_order_amount")
        )
    )