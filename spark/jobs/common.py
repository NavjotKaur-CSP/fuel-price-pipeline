"""Shared settings for the Spark jobs."""
import os

LAKE_ROOT = os.environ.get("LAKE_ROOT", "/lake")

# Plausible retail price range in EUR/litre. Outside it the value is treated as invalid.
MIN_PRICE = 0.50
MAX_PRICE = 3.00

FUEL_COLUMNS = {"e5": "daily_e5_avg", "e10": "daily_e10_avg", "diesel": "daily_diesel_avg"}


def month_path(layer: str, dataset: str, year: int, month: int) -> str:
    return f"{LAKE_ROOT}/{layer}/{dataset}/year={year:04d}/month={month:02d}"
