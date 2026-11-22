"""Quarterly aggregation job: silver -> gold -> PostgreSQL warehouse.

Usage: submit.sh aggregate.py --year 2022 --quarter 3

Builds three marts for one quarter (snapshot_id, e.g. 2022Q3), writes them as Parquet to
gold/<mart>/snapshot_id=2022Q3 and appends them to the warehouse tables mart.<mart>.
Airflow deletes the snapshot from the warehouse before this job runs, so re-runs are safe.
"""
import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import LAKE_ROOT, month_path  # noqa: E402
from transforms import rank_brands  # noqa: E402

TOP_BRANDS = 10


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--quarter", type=int, required=True, choices=[1, 2, 3, 4])
    args = ap.parse_args()
    snapshot = f"{args.year}Q{args.quarter}"
    months = [3 * (args.quarter - 1) + i for i in (1, 2, 3)]

    spark = SparkSession.builder.appName(f"aggregate_{snapshot}").getOrCreate()
    prices = spark.read.parquet(*[month_path("silver", "prices", args.year, m) for m in months])
    stations = spark.read.parquet(month_path("silver", "stations", args.year, months[-1]))
    # stations that only appear in earlier months of the quarter
    for m in months[:-1]:
        older = spark.read.parquet(month_path("silver", "stations", args.year, m))
        stations = stations.unionByName(older.join(stations.select("station_id"), "station_id", "left_anti"))

    # brand groups: the 10 brands with the most stations, plus INDEPENDENT / UNKNOWN / OTHER
    active = prices.select("station_id").distinct().join(stations, "station_id")
    top = [r["brand"] for r in active.where(~F.col("brand").isin("INDEPENDENT", "UNKNOWN"))
           .groupBy("brand").count().orderBy(F.desc("count")).limit(TOP_BRANDS).collect()]
    brand_group = (F.when(F.col("brand").isin(top + ["INDEPENDENT", "UNKNOWN"]), F.col("brand"))
                    .otherwise(F.lit("OTHER")))
    dim = stations.select("station_id", brand_group.alias("brand_group"),
                          F.coalesce("postcode_zone", F.lit("unknown")).alias("postcode_zone"),
                          "latitude", "longitude")

    long = (prices.select("date", "station_id", "price_changes",
                          F.expr("stack(3, 'e5', e5, 'e10', e10, 'diesel', diesel) as (fuel, price)"))
            .where(F.col("price").isNotNull())
            .join(dim, "station_id", "left")
            .fillna({"brand_group": "UNKNOWN", "postcode_zone": "unknown"}))
    long.cache()

    # ---- mart 1: daily price per postcode zone ----
    region_daily = (long.groupBy("date", "postcode_zone", "fuel")
                    .agg(F.round(F.avg("price"), 4).alias("avg_price"),
                         F.min("price").alias("min_price"),
                         F.max("price").alias("max_price"),
                         F.countDistinct("station_id").cast("int").alias("stations")))

    # ---- mart 2: brands compared per quarter ----
    brand_q = rank_brands(
        long.groupBy("brand_group", "fuel")
            .agg(F.round(F.avg("price"), 4).alias("avg_price"),
                 F.countDistinct("station_id").cast("int").alias("stations"),
                 F.round(F.avg("price_changes"), 2).alias("avg_daily_price_changes")))

    # ---- mart 3: one feature row per station (input for the ML model) ----
    zone_avg = long.groupBy("postcode_zone", "fuel").agg(F.avg("price").alias("zone_avg"))
    per_station = (long.join(zone_avg, ["postcode_zone", "fuel"])
                   .groupBy("station_id", "fuel")
                   .agg(F.avg("price").alias("avg"), F.stddev("price").alias("std"),
                        F.avg(F.col("price") - F.col("zone_avg")).alias("premium")))
    wide = per_station.groupBy("station_id").pivot("fuel", ["e5", "e10", "diesel"]).agg(
        F.round(F.first("avg"), 4).alias("avg"), F.round(F.first("std"), 4).alias("std"),
        F.round(F.first("premium"), 4).alias("premium_vs_zone"))
    activity = prices.groupBy("station_id").agg(
        F.countDistinct("date").cast("int").alias("days_reported"),
        F.round(F.avg("price_changes"), 2).alias("avg_daily_price_changes"))
    features = (wide.join(activity, "station_id").join(dim, "station_id", "left")
                .fillna({"brand_group": "UNKNOWN", "postcode_zone": "unknown"}))

    marts = {
        "region_daily_price": region_daily.select(
            "date", "postcode_zone", "fuel", "avg_price", "min_price", "max_price", "stations"),
        "brand_quarterly": brand_q.select(
            "brand_group", "fuel", "avg_price", "price_rank", "stations", "avg_daily_price_changes"),
        "station_features": features.select(
            "station_id", "brand_group", "postcode_zone", "latitude", "longitude", "days_reported",
            "avg_daily_price_changes", "e5_avg", "e5_std", "e5_premium_vs_zone",
            "e10_avg", "e10_std", "e10_premium_vs_zone", "diesel_avg", "diesel_std",
            "diesel_premium_vs_zone"),
    }

    jdbc = {
        "url": os.environ["WAREHOUSE_JDBC_URL"],
        "user": os.environ["WAREHOUSE_ETL_USER"],
        "password": os.environ["WAREHOUSE_ETL_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }
    for name, df in marts.items():
        path = f"{LAKE_ROOT}/gold/{name}/snapshot_id={snapshot}"
        df.coalesce(1).write.mode("overwrite").parquet(path)  # snapshot_id is the folder name
        stored = spark.read.parquet(path).withColumn("snapshot_id", F.lit(snapshot))
        stored.write.jdbc(jdbc["url"], f"mart.{name}", mode="append",
                          properties={k: v for k, v in jdbc.items() if k != "url"})
        print(f"{name}: {stored.count()} rows loaded for {snapshot}")
    spark.stop()


if __name__ == "__main__":
    main()
