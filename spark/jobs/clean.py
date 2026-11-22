"""Monthly cleaning job: bronze -> silver.

Usage: submit.sh clean.py --year 2022 --month 1

Output (one month, replaced on every run so re-runs are safe):
  silver/prices/year=YYYY/month=MM    one row per station and day, invalid prices set to NULL
  silver/stations/year=YYYY/month=MM  one row per station (latest attributes seen that month)
  silver/_quality/YYYY-MM.json        counts of what was cleaned
  silver/_success/YYYY-MM             marker read by the quarterly DAG
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import FUEL_COLUMNS, LAKE_ROOT, month_path  # noqa: E402
from transforms import add_keys, build_prices, build_stations, quality_counts  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--month", type=int, required=True)
    args = ap.parse_args()
    period = f"{args.year:04d}-{args.month:02d}"

    spark = SparkSession.builder.appName(f"clean_{period}").getOrCreate()
    bronze = spark.read.parquet(month_path("bronze", "prices", args.year, args.month))
    rows_in = bronze.count()
    if rows_in == 0:
        raise SystemExit(f"bronze is empty for {period}")

    df = add_keys(bronze)
    quality = quality_counts(df)      # what the cleaning step will set to NULL
    prices = build_prices(df)         # fact: one row per station and day
    stations = build_stations(df)     # dimension: latest attributes per station

    prices.coalesce(2).write.mode("overwrite").parquet(month_path("silver", "prices", args.year, args.month))
    stations.coalesce(1).write.mode("overwrite").parquet(month_path("silver", "stations", args.year, args.month))

    # ---- report + success marker (written by the driver, which mounts the lake) ----
    out = spark.read.parquet(month_path("silver", "prices", args.year, args.month))
    summary = out.agg(
        F.count("*").alias("rows_out"),
        F.countDistinct("station_id").alias("stations"),
        *[F.count(f).alias(f"{f}_valid") for f in FUEL_COLUMNS],
    ).first().asDict()
    report = {"period": period, "rows_in": rows_in, **summary,
              "removed_duplicates_or_missing_keys": rows_in - summary["rows_out"],
              "invalid_values_set_to_null": quality,
              "created_at": datetime.now(timezone.utc).isoformat()}
    os.makedirs(f"{LAKE_ROOT}/silver/_quality", exist_ok=True)
    with open(f"{LAKE_ROOT}/silver/_quality/{period}.json", "w") as fh:
        json.dump(report, fh, indent=2, default=str)
    if summary["rows_out"] == 0:
        raise SystemExit(f"silver is empty for {period}")
    os.makedirs(f"{LAKE_ROOT}/silver/_success", exist_ok=True)
    open(f"{LAKE_ROOT}/silver/_success/{period}", "w").close()
    print(json.dumps(report, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
