"""Data-quality gate on the silver layer. Failing an 'error' check stops the pipeline before gold."""

from __future__ import annotations

from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataQualityError(RuntimeError):
    pass


@dataclass
class Check:
    name: str
    passed: bool
    observed: str
    expectation: str
    severity: str = "error"

    def to_dict(self) -> dict:
        return asdict(self)


def run_checks(silver: DataFrame, bronze_rows: int, rejected_rows: int, max_reject_rate: float = 0.10) -> list[Check]:
    stats = silver.agg(
        F.count("*").alias("rows"),
        F.countDistinct("trip_id").alias("distinct_ids"),
        F.sum(F.col("pickup_zone").isNull().cast("int")).alias("unmatched_zones"),
        F.sum((F.col("avg_speed_mph") > 100).cast("int")).alias("implausible_speed"),
        F.sum(F.col("trip_id").isNull().cast("int")).alias("null_ids"),
    ).first()
    rows = stats["rows"]
    reject_rate = rejected_rows / bronze_rows if bronze_rows else 1.0
    checks = [
        Check("silver_not_empty", rows > 0, f"{rows:,} rows", "> 0 rows"),
        Check("trip_id_unique", stats["distinct_ids"] == rows, f"{rows - stats['distinct_ids']} duplicates", "0 duplicates"),
        Check("trip_id_not_null", stats["null_ids"] == 0, f"{stats['null_ids']} nulls", "0 nulls"),
        Check("reject_rate", reject_rate <= max_reject_rate, f"{reject_rate:.2%}", f"<= {max_reject_rate:.0%}"),
        Check("zones_matched", stats["unmatched_zones"] == 0, f"{stats['unmatched_zones']} unmatched", "0 unmatched", "warn"),
        Check("speed_plausible", stats["implausible_speed"] <= rows * 0.001, f"{stats['implausible_speed']} trips > 100 mph", "<= 0.1% of trips", "warn"),
    ]
    return checks


def enforce(checks: list[Check]) -> None:
    failed = [c.name for c in checks if not c.passed and c.severity == "error"]
    if failed:
        raise DataQualityError(f"Data-quality gate failed: {', '.join(failed)}")
