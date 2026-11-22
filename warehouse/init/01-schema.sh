#!/bin/bash
# Runs once, when the warehouse volume is first created.
# Least privilege: etl_writer owns the marts, ml_reader can only read them.
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE ${WAREHOUSE_ETL_USER} LOGIN PASSWORD '${WAREHOUSE_ETL_PASSWORD}';
CREATE ROLE ${WAREHOUSE_READER_USER} LOGIN PASSWORD '${WAREHOUSE_READER_PASSWORD}';
REVOKE ALL ON DATABASE ${POSTGRES_DB} FROM PUBLIC;
GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${WAREHOUSE_ETL_USER}, ${WAREHOUSE_READER_USER};
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA mart AUTHORIZATION ${WAREHOUSE_ETL_USER};
GRANT USAGE ON SCHEMA mart TO ${WAREHOUSE_READER_USER};
ALTER DEFAULT PRIVILEGES FOR ROLE ${WAREHOUSE_ETL_USER} IN SCHEMA mart
  GRANT SELECT ON TABLES TO ${WAREHOUSE_READER_USER};

SET ROLE ${WAREHOUSE_ETL_USER};

CREATE TABLE mart.region_daily_price (
  snapshot_id    text             NOT NULL,
  date           date             NOT NULL,
  postcode_zone  text             NOT NULL,
  fuel           text             NOT NULL,
  avg_price      double precision,
  min_price      double precision,
  max_price      double precision,
  stations       integer,
  PRIMARY KEY (snapshot_id, date, postcode_zone, fuel)
);
COMMENT ON TABLE mart.region_daily_price IS 'Daily average/min/max price per postcode zone (first digit of the post code) and fuel, EUR/litre';

CREATE TABLE mart.brand_quarterly (
  snapshot_id              text             NOT NULL,
  brand_group              text             NOT NULL,
  fuel                     text             NOT NULL,
  avg_price                double precision,
  price_rank               integer,
  stations                 integer,
  avg_daily_price_changes  double precision,
  PRIMARY KEY (snapshot_id, brand_group, fuel)
);
COMMENT ON TABLE mart.brand_quarterly IS 'Average price per brand group and fuel for one quarter; price_rank 1 = cheapest';

CREATE TABLE mart.station_features (
  snapshot_id              text NOT NULL,
  station_id               text NOT NULL,
  brand_group              text,
  postcode_zone            text,
  latitude                 double precision,
  longitude                double precision,
  days_reported            integer,
  avg_daily_price_changes  double precision,
  e5_avg double precision, e5_std double precision, e5_premium_vs_zone double precision,
  e10_avg double precision, e10_std double precision, e10_premium_vs_zone double precision,
  diesel_avg double precision, diesel_std double precision, diesel_premium_vs_zone double precision,
  PRIMARY KEY (snapshot_id, station_id)
);
COMMENT ON TABLE mart.station_features IS 'One row per station and quarter: price level, volatility and premium vs. postcode zone (ML input)';
SQL
