# Pipeline run report

## 2024-01

| Layer | Rows |
|---|---|
| Bronze (raw) | 2,964,624 |
| Quarantined | 96,420 (3.25%) |
| Silver (valid, de-duplicated) | 2,868,204 |
| Gold: daily_zone_summary | 6,837 |
| Gold: hourly_demand | 48 |
| Gold: payment_mix | 5 |

**Quarantine reasons**

- `invalid_distance`: 59,622
- `negative_amount`: 34,138
- `trip_too_long`: 1,772
- `dropoff_not_after_pickup`: 870
- `pickup_outside_month`: 18

**Data-quality checks**

| Check | Result | Observed | Expectation |
|---|---|---|---|
| silver_not_empty | pass | 2,868,204 rows | > 0 rows |
| trip_id_unique | pass | 0 duplicates | 0 duplicates |
| trip_id_not_null | pass | 0 nulls | 0 nulls |
| reject_rate | pass | 3.25% | <= 10% |
| zones_matched | pass | 0 unmatched | 0 unmatched |
| speed_plausible | pass | 989 trips > 100 mph | <= 0.1% of trips |

**Top pickup zones by revenue**

- JFK Airport (Queens): 138,351 trips, $11,186,887
- LaGuardia Airport (Queens): 87,673 trips, $5,818,024
- Midtown Center (Manhattan): 140,080 trips, $3,355,392
- Upper East Side South (Manhattan): 140,069 trips, $2,770,755
- Times Sq/Theatre District (Manhattan): 102,893 trips, $2,763,477

Timings (s): {"download_s": 0.3, "bronze_s": 18.5, "silver_s": 36.0, "gold_s": 6.2}

## Idempotency check

Re-ran 2024-01: silver row count 2,868,204 -> 2,868,204 (identical).
