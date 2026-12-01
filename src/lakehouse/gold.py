"""Gold: business-ready aggregates for dashboards."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def daily_zone_summary(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("_month", "pickup_date", "pickup_borough", "pickup_zone")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct_card"),
        )
    )


def hourly_demand(silver: DataFrame) -> DataFrame:
    return (
        silver.withColumn("day_type", F.when(F.dayofweek("pickup_date").isin(1, 7), "weekend").otherwise("weekday"))
        .groupBy("_month", "day_type", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("pickup_date").alias("days"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("avg_speed_mph"), 2).alias("avg_speed_mph"),
        )
        .withColumn("avg_trips_per_day", F.round(F.col("trips") / F.col("days"), 1))
    )


def payment_mix(silver: DataFrame) -> DataFrame:
    total = F.sum("trips").over(Window.partitionBy("_month"))
    return (
        silver.groupBy("_month", "payment_method")
        .agg(F.count("*").alias("trips"), F.round(F.sum("total_amount"), 2).alias("revenue"))
        .withColumn("share_of_trips_pct", F.round(F.col("trips") / total * 100, 2))
    )


GOLD_TABLES = {"daily_zone_summary": daily_zone_summary, "hourly_demand": hourly_demand, "payment_mix": payment_mix}
