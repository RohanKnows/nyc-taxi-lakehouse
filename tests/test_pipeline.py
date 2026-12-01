from datetime import datetime

import pytest
from conftest import trip
from pyspark.sql import functions as F

from lakehouse.bronze import normalise_trips
from lakehouse.gold import daily_zone_summary, payment_mix
from lakehouse.quality import DataQualityError, enforce, run_checks
from lakehouse.silver import enrich, month_bounds, tag_rejects, upsert


def test_month_bounds_handles_december():
    assert month_bounds("2024-12") == ("2024-12-01", "2025-01-01")


def test_normalise_renames_casts_and_fills_missing_columns(spark):
    raw = spark.createDataFrame(
        [(2, datetime(2024, 1, 1, 1), datetime(2024, 1, 1, 2), 1.0, 132, 236, 10.0, 12.5)],
        "VendorID long, tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, trip_distance double, "
        "PULocationID long, DOLocationID long, fare_amount double, total_amount double",
    )
    out = normalise_trips(raw, "2024-01", "f.parquet")
    types = dict(out.dtypes)
    assert types["vendor_id"] == "int" and types["pickup_ts"] == "timestamp" and types["airport_fee"] == "double"
    row = out.first()
    assert row["airport_fee"] is None and row["_month"] == "2024-01" and row["_source_file"] == "f.parquet"


@pytest.mark.parametrize(
    "overrides, reason",
    [
        ({}, None),
        ({"pickup_ts": datetime(2023, 12, 31, 23)}, "pickup_outside_month"),
        ({"dropoff_ts": datetime(2024, 1, 10, 7, 0)}, "dropoff_not_after_pickup"),
        ({"dropoff_ts": datetime(2024, 1, 10, 20, 0)}, "trip_too_long"),
        ({"trip_distance": 0.0}, "invalid_distance"),
        ({"total_amount": -5.0}, "negative_amount"),
        ({"pu_location_id": 999}, "invalid_location"),
        ({"passenger_count": 12}, "invalid_passenger_count"),
        ({"pickup_ts": None}, "missing_timestamps"),
    ],
)
def test_reject_reasons(make_trips, overrides, reason):
    out = tag_rejects(make_trips([trip(**overrides)]), "2024-01").first()
    assert out["reject_reason"] == reason


def test_enrich_dedupes_and_derives_fields(make_trips, zones):
    df = make_trips([trip(), trip(), trip(vendor_id=2, payment_type=2)])
    out = enrich(df, zones).orderBy("vendor_id").collect()
    assert len(out) == 2
    first = out[0]
    assert first["trip_duration_min"] == 30.0 and first["avg_speed_mph"] == 10.0
    assert first["pickup_zone"] == "JFK Airport" and first["dropoff_borough"] == "Manhattan"
    assert first["payment_method"] == "credit_card" and first["tip_pct"] == 20.0
    assert out[1]["payment_method"] == "cash" and out[1]["tip_pct"] is None


def test_upsert_is_idempotent(spark, make_trips, zones, tmp_path):
    df = enrich(make_trips([trip(), trip(vendor_id=2)]), zones)
    path = str(tmp_path / "silver")
    upsert(spark, df, path, "trip_id", "_month")
    upsert(spark, df, path, "trip_id", "_month")
    assert spark.read.format("delta").load(path).count() == 2


def test_quality_gate_blocks_duplicates(make_trips, zones):
    df = enrich(make_trips([trip()]), zones)
    checks = run_checks(df.unionByName(df), bronze_rows=2, rejected_rows=0)
    assert not next(c for c in checks if c.name == "trip_id_unique").passed
    with pytest.raises(DataQualityError):
        enforce(checks)


def test_quality_gate_blocks_high_reject_rate(make_trips, zones):
    df = enrich(make_trips([trip()]), zones)
    with pytest.raises(DataQualityError, match="reject_rate"):
        enforce(run_checks(df, bronze_rows=10, rejected_rows=5))


def test_gold_aggregates(make_trips, zones):
    silver = enrich(make_trips([trip(), trip(vendor_id=2, total_amount=12.5, payment_type=2)]), zones)
    row = daily_zone_summary(silver).first()
    assert row["trips"] == 2 and row["revenue"] == 50.0
    mix = {r["payment_method"]: r["share_of_trips_pct"] for r in payment_mix(silver).collect()}
    assert mix == {"credit_card": 50.0, "cash": 50.0}
    assert silver.where(F.col("tip_pct").isNotNull()).count() == 1
