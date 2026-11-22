# Data profile: 2022 Daily German Retail Fuel Price Data

Source: Möhrlein, Jan-Luca (2023), "2022 Daily German Retail Fuel Price Data", Mendeley Data, V1, doi:10.17632/h8gb4rvb2x.1.
Based on Tankerkönig data (CC BY-NC-SA 4.0). File: `data/landing/2022-FY-combined.dta` (Stata, 2.5 GB). Profiled 2026-11-22.

## Size and coverage

| Measure | Value |
| --- | --- |
| Rows (one per station and day) | 5,229,015 |
| Stations | 15,354 |
| Period | 2022-01-01 to 2022-12-31 |
| Duplicate station-days | 0 |
| Price changes behind the daily averages (sum of `numer_daily_entry`) | 123,734,964 |

## Columns

`date` (timestamp), `uuid` (station id), `daily_e10_avg`, `daily_e5_avg`, `daily_diesel_avg` (EUR/litre),
`numer_daily_entry` (price changes that day), `name`, `brand`, `street`, `house_number`, `post_code`, `city`,
`latitude`, `longitude`, `first_active`, `openingtimes_json`, `_merge` (Stata merge flag).

## Data quality issues the cleaning job must handle

| Issue | E10 | E5 | Diesel | Rule |
| --- | --- | --- | --- | --- |
| Price = 0 (fuel not sold) | 302,049 | 99,136 | 464 | set to NULL |
| Price < 0 (invalid, e.g. -1 markers) | 804 | 851 | 353 | set to NULL |
| Price between 0 and 0.50 EUR | 78 | 35 | 29 | set to NULL (outlier) |
| Price above 3.00 EUR | 39 | 39 | 10 | set to NULL (outlier) |

Other issues:
- 381 rows have no station details (`_merge` = "Master only (1)"): keep prices, flag station as unknown.
- 166,344 rows have an empty `brand`: label as "independent".
- `_merge` and `openingtimes_json` are not needed for the analysis: drop them (data minimisation).

Average valid price 2022: E10 1.860, E5 1.918, diesel 1.950 EUR/litre.

## Limitation

Prices are daily averages per station, so hour-of-day analysis needs the full Tankerkönig history.
