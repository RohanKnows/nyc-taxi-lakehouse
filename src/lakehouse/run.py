"""Run the pipeline for one or more months: python -m lakehouse.run --month 2024-01"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import functions as F

from .bronze import ingest_trips, ingest_zones, write_month
from .config import Paths
from .download import download_month, download_zones
from .gold import GOLD_TABLES
from .quality import enforce, run_checks
from .silver import build_silver
from .spark import get_spark


def run_month(spark, paths: Paths, month: str) -> dict:
    timings, t = {}, time.perf_counter()
    raw = download_month(month, paths.raw)
    zones_csv = download_zones(paths.raw)
    timings["download_s"] = round(time.perf_counter() - t, 1)

    t = time.perf_counter()
    ingest_zones(spark, str(zones_csv), paths.table("bronze", "zones"))
    bronze_rows = ingest_trips(spark, str(raw), paths.table("bronze", "trips"), month)
    timings["bronze_s"] = round(time.perf_counter() - t, 1)

    t = time.perf_counter()
    silver = build_silver(
        spark, paths.table("bronze", "trips"), paths.table("bronze", "zones"),
        paths.table("silver", "trips"), paths.table("silver", "trips_quarantine"), month,
    )
    timings["silver_s"] = round(time.perf_counter() - t, 1)

    silver_df = spark.read.format("delta").load(paths.table("silver", "trips")).where(F.col("_month") == month)
    checks = run_checks(silver_df, silver["bronze_rows"], silver["rejected_rows"])
    enforce(checks)  # raises before gold if an error-level check fails

    t = time.perf_counter()
    gold_rows = {}
    for name, build in GOLD_TABLES.items():
        df = build(silver_df)
        write_month(df, paths.table("gold", name), month)
        gold_rows[name] = df.count()
    timings["gold_s"] = round(time.perf_counter() - t, 1)

    top_zones = (
        spark.read.format("delta").load(paths.table("gold", "daily_zone_summary")).where(F.col("_month") == month)
        .groupBy("pickup_borough", "pickup_zone").agg(F.sum("trips").alias("trips"), F.round(F.sum("revenue"), 0).alias("revenue"))
        .orderBy(F.desc("revenue")).limit(5).collect()
    )
    return {
        "month": month, "bronze_rows": bronze_rows, **silver, "checks": [c.to_dict() for c in checks],
        "gold_rows": gold_rows, "timings": timings, "top_zones": [r.asDict() for r in top_zones],
    }


def to_markdown(results: list[dict], idempotency: dict | None) -> str:
    out = ["# Pipeline run report", ""]
    for r in results:
        rr = r["rejected_rows"] / r["bronze_rows"]
        out += [
            f"## {r['month']}", "",
            "| Layer | Rows |", "|---|---|",
            f"| Bronze (raw) | {r['bronze_rows']:,} |",
            f"| Quarantined | {r['rejected_rows']:,} ({rr:.2%}) |",
            f"| Silver (valid, de-duplicated) | {r['silver_rows']:,} |",
        ]
        out += [f"| Gold: {k} | {v:,} |" for k, v in r["gold_rows"].items()]
        out += ["", "**Quarantine reasons**", ""] + [f"- `{k}`: {v:,}" for k, v in r["rejects_by_reason"].items()]
        out += ["", "**Data-quality checks**", "", "| Check | Result | Observed | Expectation |", "|---|---|---|---|"]
        out += [f"| {c['name']} | {'pass' if c['passed'] else 'FAIL (' + c['severity'] + ')'} | {c['observed']} | {c['expectation']} |" for c in r["checks"]]
        out += ["", "**Top pickup zones by revenue**", ""]
        out += [f"- {z['pickup_zone']} ({z['pickup_borough']}): {z['trips']:,} trips, ${z['revenue']:,.0f}" for z in r["top_zones"]]
        out += ["", f"Timings (s): {json.dumps(r['timings'])}", ""]
    if idempotency:
        verdict = "identical" if idempotency["before"] == idempotency["after"] else "DIFFERENT"
        out += ["## Idempotency check", "", f"Re-ran {idempotency['month']}: silver row count {idempotency['before']:,} -> {idempotency['after']:,} ({verdict}).", ""]
    return "\n".join(out)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--month", action="append", required=True, help="YYYY-MM, can be repeated")
    p.add_argument("--check-idempotency", action="store_true", help="re-run the last month and compare row counts")
    p.add_argument("--report", default="reports/run_report.md")
    args = p.parse_args(argv)

    spark, paths = get_spark(), Paths.from_env()
    results = [run_month(spark, paths, m) for m in args.month]
    idem = None
    if args.check_idempotency:
        before = results[-1]["silver_rows"]
        after = run_month(spark, paths, args.month[-1])["silver_rows"]
        idem = {"month": args.month[-1], "before": before, "after": after}
    Path(args.report).parent.mkdir(parents=True, exist_ok=True)
    Path(args.report).write_text(to_markdown(results, idem))
    print(Path(args.report).read_text())
    if idem and idem["before"] != idem["after"]:
        raise SystemExit("Idempotency check failed")


if __name__ == "__main__":
    main()
