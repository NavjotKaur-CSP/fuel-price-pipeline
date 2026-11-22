# Data dictionary

All prices are in EUR per litre. Dates are local dates (Europe/Berlin).

## Data lake (Docker volume `lake`)

| Path | Layer | Grain | Written by | Content |
| --- | --- | --- | --- | --- |
| `bronze/prices/year=YYYY/month=MM/` | bronze | source row | ingestion service | Source rows for one month, unchanged (Parquet) |
| `bronze/_manifests/YYYY-MM.json` | bronze | month | ingestion service | Source file, size, rows scanned/written, timestamps |
| `silver/prices/year=YYYY/month=MM/` | silver | station × day | `clean.py` | `date`, `station_id`, `e5`, `e10`, `diesel`, `price_changes` |
| `silver/stations/year=YYYY/month=MM/` | silver | station | `clean.py` | `station_id`, `name`, `brand`, `post_code`, `postcode_zone`, `city`, `latitude`, `longitude`, `first_active` |
| `silver/_quality/YYYY-MM.json` | silver | month | `clean.py` | Rows in/out, valid values per fuel, values set to NULL by rule |
| `silver/_success/YYYY-MM` | silver | month | `clean.py` | Marker read by `build_quarterly` |
| `gold/<mart>/snapshot_id=YYYYQn/` | gold | see marts | `aggregate.py` | Same content as the warehouse marts |

## Cleaning rules (bronze → silver)

| Rule | Action |
| --- | --- |
| Price is 0 (fuel not sold), negative, below 0.50 or above 3.00 | set to NULL |
| Same station and day twice | keep one row |
| Station id | lower case, trimmed |
| Brand empty | `INDEPENDENT`; station without master data → `UNKNOWN`; others upper case |
| Post code not 5 digits | NULL; `postcode_zone` = first digit of a valid post code |
| `street`, `house_number`, `openingtimes_json`, `_merge` | dropped (data minimisation) |

## Warehouse (`fuel` database, schema `mart`)

Every table has `snapshot_id` (e.g. `2022Q3`) as part of its primary key. A quarter is deleted
and reloaded as a whole, so re-runs never create duplicates.

### `mart.region_daily_price` (day × postcode zone × fuel)

| Column | Type | Meaning |
| --- | --- | --- |
| `date` | date | Day |
| `postcode_zone` | text | First digit of the post code (0–9) or `unknown` |
| `fuel` | text | `e5`, `e10` or `diesel` |
| `avg_price`, `min_price`, `max_price` | double | Price statistics over all stations in the zone |
| `stations` | integer | Stations with a valid price that day |

### `mart.brand_quarterly` (quarter × brand group × fuel)

| Column | Type | Meaning |
| --- | --- | --- |
| `brand_group` | text | 10 brands with most stations, `INDEPENDENT`, `OTHER`, `UNKNOWN` |
| `fuel` | text | `e5`, `e10` or `diesel` |
| `avg_price` | double | Average daily price |
| `price_rank` | integer | 1 = cheapest; NULL for `UNKNOWN` and groups under 50 stations |
| `stations` | integer | Stations in the group |
| `avg_daily_price_changes` | double | Average price changes per station and day |

### `mart.station_features` (quarter × station, input for the ML model)

| Column | Type | Meaning |
| --- | --- | --- |
| `station_id` | text | Station UUID |
| `brand_group`, `postcode_zone` | text | As above |
| `latitude`, `longitude` | double | Location |
| `days_reported` | integer | Days with data in the quarter |
| `avg_daily_price_changes` | double | Average price changes per day |
| `<fuel>_avg`, `<fuel>_std` | double | Mean and standard deviation of the daily price |
| `<fuel>_premium_vs_zone` | double | Average difference to the postcode-zone mean (positive = more expensive) |

## Access

| Role | Rights |
| --- | --- |
| `warehouse_admin` | Database owner, used only for setup |
| `etl_writer` | Owns the `mart` tables; used by Airflow and Spark to load data |
| `ml_reader` | Read-only on `mart`; used by the ML application and analysts |
