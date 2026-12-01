"""Bronze: land raw data as-is, with a stable schema and ingestion metadata."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Source column -> (target column, type). TLC files vary slightly in naming between years.
TRIP_SCHEMA = {
    "VendorID": ("vendor_id", "int"),
    "tpep_pickup_datetime": ("pickup_ts", "timestamp"),
    "tpep_dropoff_datetime": ("dropoff_ts", "timestamp"),
    "passenger_count": ("passenger_count", "int"),
    "trip_distance": ("trip_distance", "double"),
    "RatecodeID": ("ratecode_id", "int"),
    "store_and_fwd_flag": ("store_and_fwd_flag", "string"),
    "PULocationID": ("pu_location_id", "int"),
    "DOLocationID": ("do_location_id", "int"),
    "payment_type": ("payment_type", "int"),
    "fare_amount": ("fare_amount", "double"),
    "extra": ("extra", "double"),
    "mta_tax": ("mta_tax", "double"),
    "tip_amount": ("tip_amount", "double"),
    "tolls_amount": ("tolls_amount", "double"),
    "improvement_surcharge": ("improvement_surcharge", "double"),
    "total_amount": ("total_amount", "double"),
    "congestion_surcharge": ("congestion_surcharge", "double"),
    "airport_fee": ("airport_fee", "double"),
}


def normalise_trips(df: DataFrame, month: str, source_file: str) -> DataFrame:
    """Rename and cast to the bronze contract. Missing source columns become typed nulls."""
    lower = {c.lower(): c for c in df.columns}
    cols = []
    for src, (dst, typ) in TRIP_SCHEMA.items():
        actual = lower.get(src.lower())
        cols.append((F.col(actual) if actual else F.lit(None)).cast(typ).alias(dst))
    return df.select(
        *cols,
        F.lit(source_file).alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
        F.lit(month).alias("_month"),
    )


def write_month(df: DataFrame, path: str, month: str, partition_col: str = "_month") -> None:
    """Overwrite only this month's partition, so re-running a month is idempotent."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{partition_col} = '{month}'")
        .partitionBy(partition_col)
        .save(path)
    )


def ingest_trips(spark: SparkSession, raw_file: str, bronze_path: str, month: str) -> int:
    df = normalise_trips(spark.read.parquet(raw_file), month, raw_file.split("/")[-1])
    write_month(df, bronze_path, month)
    return spark.read.format("delta").load(bronze_path).where(F.col("_month") == month).count()


def ingest_zones(spark: SparkSession, csv_file: str, path: str) -> int:
    zones = (
        spark.read.option("header", True).csv(csv_file)
        .select(
            F.col("LocationID").cast("int").alias("location_id"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"),
            F.col("service_zone").alias("service_zone"),
        )
    )
    zones.write.format("delta").mode("overwrite").save(path)
    return zones.count()
