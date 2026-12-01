import os
from datetime import datetime

import pytest

os.environ.setdefault("SPARK_MASTER", "local[1]")
os.environ.setdefault("SHUFFLE_PARTITIONS", "1")


@pytest.fixture(scope="session")
def spark():
    from lakehouse.spark import get_spark

    s = get_spark("tests")
    yield s
    s.stop()


def trip(**overrides):
    base = dict(
        vendor_id=1, pickup_ts=datetime(2024, 1, 10, 8, 0), dropoff_ts=datetime(2024, 1, 10, 8, 30),
        passenger_count=1, trip_distance=5.0, ratecode_id=1, store_and_fwd_flag="N", pu_location_id=132,
        do_location_id=236, payment_type=1, fare_amount=30.0, extra=0.0, mta_tax=0.5, tip_amount=6.0,
        tolls_amount=0.0, improvement_surcharge=1.0, total_amount=37.5, congestion_surcharge=0.0,
        airport_fee=0.0, _source_file="test.parquet", _ingested_at=datetime(2024, 2, 1), _month="2024-01",
    )
    base.update(overrides)
    return base


@pytest.fixture
def make_trips(spark):
    from lakehouse.bronze import TRIP_SCHEMA

    order = [v[0] for v in TRIP_SCHEMA.values()] + ["_source_file", "_ingested_at", "_month"]
    types = dict(TRIP_SCHEMA.values()) | {"_source_file": "string", "_ingested_at": "timestamp", "_month": "string"}
    ddl = ", ".join(f"{c} {types[c]}" for c in order)

    def _make(rows):
        return spark.createDataFrame([tuple(r[c] for c in order) for r in rows], ddl)

    return _make


@pytest.fixture
def zones(spark):
    return spark.createDataFrame(
        [(132, "Queens", "JFK Airport", "Airports"), (236, "Manhattan", "Upper East Side North", "Yellow Zone")],
        "location_id int, borough string, zone string, service_zone string",
    )
