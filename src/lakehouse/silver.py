"""Silver: validated, de-duplicated, enriched trips. Invalid rows go to a quarantine table with a reason."""

from __future__ import annotations

from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

PAYMENT_TYPES = {1: "credit_card", 2: "cash", 3: "no_charge", 4: "dispute", 5: "unknown", 6: "voided"}
MAX_TRIP_HOURS = 6
MAX_DISTANCE_MILES = 200


def month_bounds(month: str) -> tuple[str, str]:
    y, m = map(int, month.split("-"))
    start = date(y, m, 1)
    end = date(y + (m == 12), 1 if m == 12 else m + 1, 1)
    return start.isoformat(), end.isoformat()


def validation_rules(month: str) -> list[tuple[str, Column]]:
    """(reason, condition that must hold). Order matters: a row is tagged with its first failure."""
    start, end = month_bounds(month)
    duration_h = (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 3600
    return [
        ("missing_timestamps", F.col("pickup_ts").isNotNull() & F.col("dropoff_ts").isNotNull()),
        ("pickup_outside_month", (F.col("pickup_ts") >= F.lit(start).cast("timestamp")) & (F.col("pickup_ts") < F.lit(end).cast("timestamp"))),
        ("dropoff_not_after_pickup", F.col("dropoff_ts") > F.col("pickup_ts")),
        ("trip_too_long", duration_h <= MAX_TRIP_HOURS),
        ("invalid_distance", (F.col("trip_distance") > 0) & (F.col("trip_distance") <= MAX_DISTANCE_MILES)),
        ("negative_amount", (F.col("fare_amount") >= 0) & (F.col("total_amount") >= 0)),
        ("invalid_location", F.col("pu_location_id").between(1, 265) & F.col("do_location_id").between(1, 265)),
        ("invalid_passenger_count", F.coalesce(F.col("passenger_count"), F.lit(1)).between(0, 9)),
    ]


def tag_rejects(df: DataFrame, month: str) -> DataFrame:
    reason = F.lit(None).cast("string")
    for name, ok in reversed(validation_rules(month)):
        reason = F.when(~F.coalesce(ok, F.lit(False)), F.lit(name)).otherwise(reason)
    return df.withColumn("reject_reason", reason)


def trip_id() -> Column:
    keys = ["vendor_id", "pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id", "trip_distance", "total_amount"]
    return F.sha2(F.concat_ws("|", *[F.coalesce(F.col(k).cast("string"), F.lit("")) for k in keys]), 256)


def enrich(valid: DataFrame, zones: DataFrame) -> DataFrame:
    payment = F.create_map(*[x for k, v in PAYMENT_TYPES.items() for x in (F.lit(k), F.lit(v))])
    pu = zones.select(F.col("location_id").alias("pu_location_id"), F.col("borough").alias("pickup_borough"), F.col("zone").alias("pickup_zone"))
    do = zones.select(F.col("location_id").alias("do_location_id"), F.col("borough").alias("dropoff_borough"), F.col("zone").alias("dropoff_zone"))
    duration_min = (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 60
    return (
        valid.withColumn("trip_id", trip_id())
        .dropDuplicates(["trip_id"])
        .withColumn("trip_duration_min", F.round(duration_min, 2))
        .withColumn("avg_speed_mph", F.round(F.col("trip_distance") / (duration_min / 60), 2))
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("payment_method", F.coalesce(payment[F.col("payment_type")], F.lit("unknown")))
        .withColumn(
            "tip_pct",
            F.when((F.col("payment_type") == 1) & (F.col("fare_amount") > 0), F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2)),
        )
        .join(F.broadcast(pu), "pu_location_id", "left")
        .join(F.broadcast(do), "do_location_id", "left")
        .drop("_ingested_at", "_source_file")
    )


def upsert(spark: SparkSession, df: DataFrame, path: str, key: str, partition_col: str) -> None:
    """MERGE on the business key: re-processing a month updates rows instead of duplicating them."""
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").partitionBy(partition_col).save(path)
        return
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(df.alias("s"), f"t.{key} = s.{key} AND t.{partition_col} = s.{partition_col}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def build_silver(spark: SparkSession, bronze_path: str, zones_path: str, silver_path: str, quarantine_path: str, month: str) -> dict:
    from .bronze import write_month

    bronze = spark.read.format("delta").load(bronze_path).where(F.col("_month") == month)
    tagged = tag_rejects(bronze, month).cache()
    rejects = tagged.where(F.col("reject_reason").isNotNull())
    write_month(rejects, quarantine_path, month)
    valid = enrich(tagged.where(F.col("reject_reason").isNull()).drop("reject_reason"), spark.read.format("delta").load(zones_path))
    upsert(spark, valid, silver_path, key="trip_id", partition_col="_month")

    counts = {r["reject_reason"]: r["count"] for r in rejects.groupBy("reject_reason").count().collect()}
    result = {
        "bronze_rows": tagged.count(),
        "rejected_rows": sum(counts.values()),
        "rejects_by_reason": dict(sorted(counts.items(), key=lambda kv: -kv[1])),
        "silver_rows": spark.read.format("delta").load(silver_path).where(F.col("_month") == month).count(),
    }
    tagged.unpersist()
    return result
