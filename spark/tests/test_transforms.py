"""Unit tests for the cleaning and ranking rules.

Run inside the Airflow container (it has Java and PySpark):
    docker compose exec airflow-scheduler python -m unittest discover -s /opt/pipeline/tests -v
or simply:  make test
"""
import os
import sys
import unittest
import warnings

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))

from pyspark.sql import SparkSession  # noqa: E402

from transforms import add_keys, build_prices, build_stations, quality_counts, rank_brands  # noqa: E402

COLUMNS = ["date", "uuid", "daily_e10_avg", "daily_e5_avg", "daily_diesel_avg", "numer_daily_entry",
           "name", "brand", "post_code", "city", "latitude", "longitude", "first_active", "_merge"]


def row(date, uuid, e10, e5, diesel, changes=5, brand="ARAL", post_code="10115", merge="Matched (3)"):
    return (date, uuid, e10, e5, diesel, float(changes), " Station ", brand, post_code, "Berlin",
            52.5, 13.4, "2014-06-08 00:00:00+02", merge)


class TransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # PySpark leaves local sockets open on purpose; hide that noise in the test output
        warnings.simplefilter("ignore", ResourceWarning)
        cls.spark = (SparkSession.builder.master("local[1]").appName("tests")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def bronze(self, rows):
        return add_keys(self.spark.createDataFrame(rows, COLUMNS))

    def test_invalid_prices_become_null(self):
        df = self.bronze([
            row("2022-01-01 08:00:00+01", "A", 0.0, -1.0, 1.65),   # zero, negative, valid
            row("2022-01-02 08:00:00+01", "A", 0.2, 3.5, 1.70),    # too low, too high, valid
        ])
        out = {r["date"].day: r for r in build_prices(df).collect()}
        self.assertIsNone(out[1]["e10"])
        self.assertIsNone(out[1]["e5"])
        self.assertAlmostEqual(out[1]["diesel"], 1.65, places=4)
        self.assertIsNone(out[2]["e10"])
        self.assertIsNone(out[2]["e5"])

    def test_quality_counts_match_rules(self):
        df = self.bronze([
            row("2022-01-01 08:00:00+01", "A", 0.0, -1.0, 1.65),
            row("2022-01-02 08:00:00+01", "B", 0.2, 3.5, 1.70),
        ])
        q = quality_counts(df)
        self.assertEqual(q["e10_zero"], 1)
        self.assertEqual(q["e5_negative"], 1)
        self.assertEqual(q["e10_out_of_range"], 1)
        self.assertEqual(q["e5_out_of_range"], 1)
        self.assertEqual(q["diesel_zero"], 0)
        self.assertEqual(q["missing_keys"], 0)

    def test_one_row_per_station_and_day(self):
        df = self.bronze([
            row("2022-01-01 08:00:00+01", "A", 1.7, 1.8, 1.6),
            row("2022-01-01 18:00:00+01", " a ", 1.7, 1.8, 1.6),   # same station, other spelling
            row("2022-01-01 08:00:00+01", "B", 1.7, 1.8, 1.6),
        ])
        self.assertEqual(build_prices(df).count(), 2)

    def test_station_brand_and_postcode_rules(self):
        df = self.bronze([
            row("2022-01-01 08:00:00+01", "A", 1.7, 1.8, 1.6, brand=" aral "),
            row("2022-01-01 08:00:00+01", "B", 1.7, 1.8, 1.6, brand="", post_code="1011"),
            row("2022-01-01 08:00:00+01", "C", 1.7, 1.8, 1.6, brand=None, merge="Master only (1)"),
        ])
        st = {r["station_id"]: r for r in build_stations(df).collect()}
        self.assertEqual(st["a"]["brand"], "ARAL")
        self.assertEqual(st["a"]["postcode_zone"], "1")
        self.assertEqual(st["b"]["brand"], "INDEPENDENT")
        self.assertIsNone(st["b"]["post_code"])          # invalid post code removed
        self.assertEqual(st["c"]["brand"], "UNKNOWN")
        self.assertNotIn("street", build_stations(df).columns)

    def test_small_and_unknown_groups_get_no_rank(self):
        brand_q = self.spark.createDataFrame([
            ("JET", "e5", 1.87, 687), ("ARAL", "e5", 1.91, 2262),
            ("UNKNOWN", "e5", 1.80, 2), ("TINY", "e5", 1.70, 10),
        ], ["brand_group", "fuel", "avg_price", "stations"])
        ranks = {r["brand_group"]: r["price_rank"] for r in rank_brands(brand_q).collect()}
        self.assertEqual(ranks["JET"], 1)
        self.assertEqual(ranks["ARAL"], 2)
        self.assertIsNone(ranks["UNKNOWN"])
        self.assertIsNone(ranks["TINY"])


if __name__ == "__main__":
    unittest.main()
