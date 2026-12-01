"""Fetch raw files from the NYC Taxi & Limousine Commission (TLC) open data site."""

from __future__ import annotations

import urllib.request
from pathlib import Path

from .config import ZONES_URL, trip_url


def _fetch(url: str, dest: Path) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not dest.exists():
        tmp = dest.with_suffix(dest.suffix + ".part")
        urllib.request.urlretrieve(url, tmp)
        tmp.rename(dest)
    return dest


def download_month(month: str, raw_dir: Path) -> Path:
    return _fetch(trip_url(month), raw_dir / f"yellow_tripdata_{month}.parquet")


def download_zones(raw_dir: Path) -> Path:
    return _fetch(ZONES_URL, raw_dir / "taxi_zone_lookup.csv")
