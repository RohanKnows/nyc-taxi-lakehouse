from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

TLC_BASE = "https://d37ci6vzurychx.cloudfront.net"


@dataclass(frozen=True)
class Paths:
    root: Path

    @classmethod
    def from_env(cls) -> Paths:
        return cls(Path(os.getenv("LAKE_DIR", "lake")).resolve())

    @property
    def raw(self) -> Path:
        return self.root / "raw"

    def table(self, layer: str, name: str) -> str:
        return str(self.root / layer / name)


def trip_url(month: str) -> str:
    return f"{TLC_BASE}/trip-data/yellow_tripdata_{month}.parquet"


ZONES_URL = f"{TLC_BASE}/misc/taxi_zone_lookup.csv"
