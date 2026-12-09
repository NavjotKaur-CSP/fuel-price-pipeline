# Fuel price batch pipeline

Batch-processing data backend for a quarterly machine-learning application, built for the
IU course *Data Engineering (DLMDSEDE02)*, Task 1. It ingests daily German fuel prices,
cleans them, aggregates them per quarter and delivers them to a PostgreSQL warehouse.
Every component runs as its own Docker container; the whole system is defined in
`docker-compose.yml` (Infrastructure as Code) and starts with one command.

## Architecture

| Layer | Service (container) | Image | Job |
| --- | --- | --- | --- |
| Ingestion | `ingestion` | custom, `python:3.11-slim` | REST service: copies one month of the source file unchanged into **bronze** (Parquet) |
| Storage | `lake` volume | Docker volume | Parquet data lake: `bronze/` raw, `silver/` clean, `gold/` aggregated |
| Storage / delivery | `warehouse` | `postgres:16` | `mart` schema read by the ML application (read-only user `ml_reader`) |
| Processing | `spark-master`, `spark-worker` ×2 | `apache/spark:3.5.6` | `clean.py` (monthly, bronze → silver), `aggregate.py` (quarterly, silver → gold → warehouse) |
| Orchestration | `airflow-webserver`, `airflow-scheduler`, `airflow-db` | custom, `apache/airflow:2.10.5` | DAGs `ingest_monthly` and `build_quarterly`, retries, quality gates |

```
source file ──> ingestion ──> lake/bronze ──> Spark clean ──> lake/silver ──> Spark aggregate ──> lake/gold ──> warehouse.mart ──> ML app
                    ▲                               ▲                                ▲
                    └──────────────── Airflow: ingest_monthly (@monthly) ───────────┘  build_quarterly (1 Jan/Apr/Jul/Oct)
```

Schedule: ingest and clean **monthly**, aggregate and deliver **quarterly**. Because the DAGs
have `catchup=True`, starting them backfills all of 2022 (12 monthly runs, 4 quarterly runs).

## Data

Möhrlein, Jan-Luca (2023), "2022 Daily German Retail Fuel Price Data", Mendeley Data, V1,
doi:10.17632/h8gb4rvb2x.1, based on [Tankerkönig](https://creativecommons.tankerkoenig.de) data
(CC BY-NC-SA 4.0). 5,229,015 rows (station × day), 15,354 stations, 1 Jan – 31 Dec 2022.
The data is **not** in this repository: download it and put `2022-FY-combined.dta` into
`data/landing/`. See `docs/data-profile-2022.md` for the data profile.

## Run it

Requirements: Docker Desktop with at least 6 GB memory for Docker (8 GB recommended), ~10 GB free disk.

```bash
make env      # or: python3 scripts/make_env.py   -> creates .env with fresh passwords
make up       # or: docker compose up -d --build  -> first build takes 5-10 minutes
make status   # all services "Up", most of them "(healthy)"
```

1. Open Airflow at <http://localhost:8080> (user `admin`, password `AIRFLOW_ADMIN_PASSWORD` in `.env`).
2. Switch on (unpause) `ingest_monthly`, then `build_quarterly`.
3. Spark UI: <http://localhost:8081>.
4. Query the result:

```bash
make query    # brand ranking for Super E5 in Q3 2022, as the read-only ML user
```

More queries: `docs/example-queries.sql`. Tables and columns: `docs/data-dictionary.md`.

Run the unit tests for the cleaning and ranking rules (stack must be running):

```bash
make test
```

Stop with `docker compose down` (data is kept in volumes) or `docker compose down -v` (deletes all data).

## Output tables (`mart` schema)

| Table | Grain | Use |
| --- | --- | --- |
| `region_daily_price` | day × postcode zone × fuel | price trends and regional differences |
| `brand_quarterly` | quarter × brand group × fuel | brand vs. independent stations, price rank |
| `station_features` | quarter × station | ML features: price level, volatility, premium vs. zone, activity |

Every row carries a `snapshot_id` (e.g. `2022Q3`) so models can be retrained on any quarter.

## Reliability, scalability, maintainability

- **Reliability:** healthchecks and `restart: unless-stopped`; Airflow retries with back-off;
  every task is idempotent (a month or quarter is replaced, never duplicated); quality gates
  stop the pipeline on bad data; bronze keeps the raw data so silver/gold can be rebuilt.
- **Scalability:** `docker compose up -d --scale spark-worker=4`; columnar, partitioned Parquet
  (`year=/month=`); storage and compute are separate services.
- **Maintainability:** one compose file, pinned image versions, configuration in `.env`,
  one small job per stage, web UIs for logs (Airflow, Spark).

## Resource use

Measured with `docker stats` on a MacBook Air (M4, 16 GB, 7.75 GB for Docker), before and
after tuning in Phase 3:

| | Before | After |
|---|---|---|
| All containers at rest | 2.4 GB | 1.8-2.0 GB |
| Peak during the quarterly Spark job | 5.75 GB | 4.7 GB |
| Ingestion service after a monthly run | 2.6 GB (kept) | 0.14 GB (released) |

What changed:
- Spark executor and driver memory 1 GB -> 768 MB; master/worker daemons capped at 256 MB.
- Airflow web server runs one worker (single user).
- Every container has a `mem_limit`, so one service cannot take all memory; Docker restarts
  it if it goes over and Airflow retries the task.
- Reading the yearly `.dta` file needs about 3 GB, because pandas loads the file's long-text
  table for the whole year at once. The ingestion service therefore does the work in a
  short-lived child process, so the memory is returned after every run.
  With monthly source files this peak would be much smaller.

## Security, governance, data protection

- Secrets live only in `.env` (git-ignored); `.env.example` documents them.
- All services share one private Docker network; only the web UIs and the warehouse port
  are published, and only on `127.0.0.1` (not reachable from other machines).
- Containers run as a non-root user; the source data is mounted read-only.
- Least privilege in the warehouse: `etl_writer` loads data, `ml_reader` can only read `mart`.
- The data contains no personal data (stations are businesses); unneeded columns (street,
  house number, opening hours) are dropped in silver (data minimisation).
- Lineage: bronze manifests (`bronze/_manifests`), quality reports (`silver/_quality`),
  Airflow run history; licence attribution above.

## Project structure

```
docker-compose.yml        all services (IaC)
.env.example              configuration template
ingestion/                ingestion microservice (FastAPI)
spark/jobs/               clean.py, aggregate.py, transforms.py (testable rules), common.py
spark/tests/              unit tests for the cleaning and ranking rules
spark/bin/submit.sh       spark-submit wrapper used by Airflow
airflow/                  Airflow image + DAGs
warehouse/init/           warehouse schema, roles and tables
docs/                     architecture diagram, data profile, data dictionary, example queries
scripts/make_env.py       creates .env with random passwords
Makefile                  short commands: make up / test / query / down
data/landing/             source file (not in git)
```
