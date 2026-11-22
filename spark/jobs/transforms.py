"""Pure DataFrame transformations used by the Spark jobs.

Kept free of file paths and I/O so they can be unit-tested with small in-memory DataFrames
(see spark/tests/test_transforms.py).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import FUEL_COLUMNS, MAX_PRICE, MIN_PRICE

MIN_STATIONS_FOR_RANK = 50  # brand groups with fewer stations get no price rank


def clean_price(col_name: str):
    """Valid price in EUR/litre, or NULL when it is 0, negative or outside the plausible range."""
    c = F.col(col_name).cast("double")
    return F.when((c >= MIN_PRICE) & (c <= MAX_PRICE), F.round(c, 4))


def add_keys(bronze: DataFrame) -> DataFrame:
    """Parse the local date from the timestamp text and normalise the station id."""
    return (bronze.withColumn("date", F.to_date(F.substring("date", 1, 10)))
                  .withColumn("station_id", F.lower(F.trim("uuid"))))


def quality_counts(df: DataFrame) -> dict:
    """Count the values the cleaning step will set to NULL (for the quality report)."""
    checks = []
    for fuel, src in FUEL_COLUMNS.items():
        c = F.col(src)
        checks += [
            F.sum(F.when(c == 0, 1).otherwise(0)).alias(f"{fuel}_zero"),
            F.sum(F.when(c < 0, 1).otherwise(0)).alias(f"{fuel}_negative"),
            F.sum(F.when(((c > 0) & (c < MIN_PRICE)) | (c > MAX_PRICE), 1).otherwise(0))
             .alias(f"{fuel}_out_of_range"),
        ]
    checks.append(F.sum(F.when(F.col("date").isNull() | F.col("station_id").isNull(), 1)
                        .otherwise(0)).alias("missing_keys"))
    return {k: int(v or 0) for k, v in df.agg(*checks).first().asDict().items()}


def build_prices(df: DataFrame) -> DataFrame:
    """Fact table: one row per station and day, invalid prices set to NULL."""
    return (df.where(F.col("date").isNotNull() & F.col("station_id").isNotNull())
              .select("date", "station_id",
                      *[clean_price(src).alias(fuel) for fuel, src in FUEL_COLUMNS.items()],
                      F.col("numer_daily_entry").cast("int").alias("price_changes"))
              .dropDuplicates(["date", "station_id"]))


def build_stations(df: DataFrame) -> DataFrame:
    """Station dimension, latest attributes per station.

    Data minimisation: street, house number and opening hours are not kept.
    """
    brand = F.upper(F.trim(F.col("brand")))
    post_code = F.trim(F.col("post_code"))
    valid_pc = post_code.rlike("^[0-9]{5}$")
    latest = Window.partitionBy("station_id").orderBy(F.col("date").desc())
    return (df.where(F.col("station_id").isNotNull())
              .withColumn("rn", F.row_number().over(latest))
              .where("rn = 1")
              .select("station_id",
                      F.trim("name").alias("name"),
                      F.when(F.col("_merge").startswith("Master only"), F.lit("UNKNOWN"))
                       .when(brand.isNull() | (brand == ""), F.lit("INDEPENDENT"))
                       .otherwise(brand).alias("brand"),
                      F.when(valid_pc, post_code).alias("post_code"),
                      F.when(valid_pc, F.substring(post_code, 1, 1)).alias("postcode_zone"),
                      F.trim("city").alias("city"),
                      F.col("latitude").cast("double").alias("latitude"),
                      F.col("longitude").cast("double").alias("longitude"),
                      F.to_date(F.substring("first_active", 1, 10)).alias("first_active")))


def rank_brands(brand_q: DataFrame, min_stations: int = MIN_STATIONS_FOR_RANK) -> DataFrame:
    """Rank brand groups per fuel by average price (1 = cheapest).

    UNKNOWN and groups with fewer than `min_stations` stations get no rank.
    """
    flagged = brand_q.withColumn(
        "rankable", (F.col("brand_group") != "UNKNOWN") & (F.col("stations") >= min_stations))
    rank = Window.partitionBy("fuel", "rankable").orderBy("avg_price")
    return (flagged.withColumn("price_rank",
                               F.when(F.col("rankable"), F.dense_rank().over(rank)).cast("int"))
                   .drop("rankable"))
