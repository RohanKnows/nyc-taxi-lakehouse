# NYC Taxi Lakehouse

[![CI](https://github.com/RohanKnows/nyc-taxi-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/RohanKnows/nyc-taxi-lakehouse/actions/workflows/ci.yml)

A medallion-architecture (bronze → silver → gold) pipeline built with **PySpark** and **Delta Lake** on the public NYC TLC yellow-taxi trip records, about 3 million trips per month. It shows the parts that matter in production data engineering:
- schema contracts;
- idempotent, re-runnable loads;
- row-level validation with a quarantine table;
- a data-quality gate that blocks bad data from reaching dashboards;
- tested transformations.

CI runs the full pipeline on a real month of data on every push. The latest run's row counts, reject reasons and quality checks are in **[`reports/run_report.md`](reports/run_report.md)**.

## Results: January 2024 (from CI)

| Layer | Rows |
|---|---|
| Bronze (raw) | 2,964,624 |
| Quarantined | 96,420 (3.25%) |
| Silver (valid, de-duplicated) | 2,868,204 |

- **Most common reject reasons:**
  - zero or implausible distance: 59,622;
  - negative fare or total: 34,138, mostly refunds and voids;
  - trips over 6 hours: 1,772.
- **Quality gate:** all error-level checks pass (0 duplicate IDs, reject rate 3.25% against a 10% limit).
- **Idempotency:** re-running the month gave an identical silver row count (2,868,204).
- **Insight from gold:** JFK and LaGuardia are the top two pickup zones by revenue ($11.2M and $5.8M in January), though Midtown Center has more trips than LaGuardia.
- **Runtime on a 4-core CI runner:** about 70 seconds for bronze, silver and gold.

## Architecture

```mermaid
flowchart LR
    S[(NYC TLC parquet<br/>+ zone lookup CSV)] --> B
    subgraph Bronze
      B[trips: raw, typed,<br/>+ ingestion metadata]
      Z[zones]
    end
    B --> V{Row validation<br/>8 rules}
    V -- fails --> Q[silver.trips_quarantine<br/>with reject_reason]
    V -- passes --> E[dedupe by trip_id,<br/>derive fields, join zones]
    Z --> E
    E -->|MERGE upsert| SV[silver.trips]
    SV --> DQ{Data-quality gate}
    DQ -- error --> X[Stop: gold not updated]
    DQ -- pass --> G1[gold.daily_zone_summary]
    DQ -- pass --> G2[gold.hourly_demand]
    DQ -- pass --> G3[gold.payment_mix]
```

| Layer | Table | What it holds |
|---|---|---|
| Bronze | `trips`, `zones` | Source data with a fixed schema (renamed, typed columns), plus `_source_file`, `_ingested_at` and `_month`. |
| Silver | `trips` | Valid trips, de-duplicated on a hashed `trip_id`, with duration, speed, payment method, tip % and pickup/drop-off zones. |
| Silver | `trips_quarantine` | Rows that failed validation, each tagged with the first rule it broke. |
| Gold | `daily_zone_summary` | Trips, revenue, average fare, distance, duration and card tip % per day and pickup zone. |
| Gold | `hourly_demand` | Average trips per hour, split by weekday and weekend. |
| Gold | `payment_mix` | Share of trips and revenue by payment method. |

## Design decisions

- **Idempotent by design.** Bronze, quarantine and gold overwrite only the month being processed (Delta `replaceWhere`). Silver uses a Delta `MERGE` on `trip_id`. Re-running a month therefore never duplicates data. CI proves it by running January twice and comparing silver row counts.
- **Schema contract at the edge.** TLC files change column names and types over the years (`Airport_fee` vs `airport_fee`, int vs double). Bronze maps them to one typed schema, and missing columns become typed nulls instead of breaking downstream jobs.
- **Quarantine, don't drop.** Every rejected row is kept, with a reason, so data issues can be measured and fixed at the source. The rules cover:
  - pickups outside the month;
  - drop-off at or before pickup;
  - trips over 6 hours;
  - distances of 0 or over 200 miles;
  - negative amounts;
  - unknown zone IDs;
  - impossible passenger counts.
- **Quality gate before gold.** Error-level checks are silver not empty, `trip_id` unique and not null, and reject rate ≤ 10%. If any fails, the run stops and dashboards keep yesterday's numbers rather than wrong ones. Warning-level checks (unmatched zones, implausible speeds) are reported without stopping the run.
- **Tested transformations.** Unit tests run real Spark and Delta locally against small hand-built DataFrames. They cover every reject rule, de-duplication, derived fields, MERGE idempotency, the quality gate and the gold aggregates.

## Run it

Requires Java 17 and Python 3.10+.

```bash
pip install -r requirements-dev.txt
pytest -q                                                          # unit tests
PYTHONPATH=src python -m lakehouse.run --month 2024-01             # one month
PYTHONPATH=src python -m lakehouse.run --month 2024-01 --month 2024-02 --check-idempotency
```

Tables are written under `./lake/` (set `LAKE_DIR` to change it). Raw files are downloaded once from the TLC open-data site.

## Layout

```
src/lakehouse/
  config.py     paths and source URLs
  spark.py      Spark session with Delta Lake
  download.py   fetch TLC files
  bronze.py     schema contract, ingestion metadata, partition overwrite
  silver.py     validation rules, quarantine, enrichment, MERGE upsert
  quality.py    data-quality checks and the gate
  gold.py       aggregate tables
  run.py        orchestration, idempotency check, markdown run report
tests/          Spark + Delta unit tests
reports/        latest run report from CI
```

## Next steps

- Schedule monthly runs with Airflow or Databricks Workflows, and backfill 2023–2024.
- Add Z-ordering on `pickup_date` and table maintenance (`OPTIMIZE` / `VACUUM`).
- Publish the gold tables to a BI tool, and add freshness alerts.

Data: [NYC Taxi & Limousine Commission trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (public).
