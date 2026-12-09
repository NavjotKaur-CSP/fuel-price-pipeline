"""Ingestion service.

POST /ingest?year=2022&month=1 copies one month of the source file into the bronze layer:
    /lake/bronze/prices/year=2022/month=01/part-00000.parquet
The data is not changed (bronze = raw copy). Re-running a month replaces that month only,
so the call is idempotent and safe to retry.
"""
import json
import logging
import multiprocessing as mp
import os
import shutil
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from fastapi import FastAPI, HTTPException

SOURCE_FILE = Path(os.environ.get("SOURCE_FILE", "/data/landing/2022-FY-combined.dta"))
LAKE_ROOT = Path(os.environ.get("LAKE_ROOT", "/lake"))
CHUNK_ROWS = int(os.environ.get("CHUNK_ROWS", "250000"))

EXPECTED_COLUMNS = [
    "date", "uuid", "daily_e10_avg", "daily_e5_avg", "daily_diesel_avg", "numer_daily_entry",
    "name", "brand", "street", "house_number", "post_code", "city", "latitude", "longitude",
    "first_active", "openingtimes_json", "_merge",
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingestion")
app = FastAPI(title="fuel-price ingestion service")


@app.get("/health")
def health():
    return {"status": "ok", "source_file_present": SOURCE_FILE.exists()}


def _to_arrow(df: pd.DataFrame) -> pa.Table:
    df = df.copy()
    for col in df.columns:
        if isinstance(df[col].dtype, pd.CategoricalDtype):
            df[col] = df[col].astype(str)
    return pa.Table.from_pandas(df, preserve_index=False)


@app.post("/ingest")
def ingest(year: int, month: int):
    if not (2000 <= year <= 2100 and 1 <= month <= 12):
        raise HTTPException(400, "year/month out of range")
    if not SOURCE_FILE.exists():
        raise HTTPException(500, f"source file missing: {SOURCE_FILE}")
    # The work runs in a short-lived child process. Opening the .dta file makes pandas load
    # the long-text (strL) table of the whole year, about 3 GB. Python does not give that
    # memory back to the system, but a process that ends does, so the service drops back
    # to its normal ~70 MB after every run.
    with ProcessPoolExecutor(max_workers=1, mp_context=mp.get_context("spawn")) as pool:
        status, payload = pool.submit(_ingest_month, year, month).result()
    if status != 200:
        raise HTTPException(status, payload)
    return payload


def _ingest_month(year: int, month: int) -> tuple:
    """Copy one month into bronze. Returns (http_status, manifest_or_error_text)."""
    period = f"{year:04d}-{month:02d}"
    target = LAKE_ROOT / "bronze" / "prices" / f"year={year:04d}" / f"month={month:02d}"
    staging = target.parent / f".staging-month={month:02d}"
    shutil.rmtree(staging, ignore_errors=True)
    staging.mkdir(parents=True)

    rows_read = rows_written = parts = 0
    started = datetime.now(timezone.utc)
    log.info("ingesting %s from %s", period, SOURCE_FILE.name)
    with pd.read_stata(SOURCE_FILE, chunksize=CHUNK_ROWS) as reader:
        for chunk in reader:
            if rows_read == 0:
                missing = [c for c in EXPECTED_COLUMNS if c not in chunk.columns]
                if missing:
                    shutil.rmtree(staging, ignore_errors=True)
                    return 422, f"schema check failed, missing columns: {missing}"
            rows_read += len(chunk)
            month_rows = chunk[chunk["date"].astype(str).str.startswith(period)]
            if len(month_rows):
                pq.write_table(_to_arrow(month_rows), staging / f"part-{parts:05d}.parquet")
                parts += 1
                rows_written += len(month_rows)

    if rows_written == 0:
        shutil.rmtree(staging, ignore_errors=True)
        return 404, f"no rows for {period} in source file"

    # swap the finished month into place (replace any earlier run of the same month)
    shutil.rmtree(target, ignore_errors=True)
    staging.rename(target)

    manifest = {
        "period": period,
        "source_file": SOURCE_FILE.name,
        "source_bytes": SOURCE_FILE.stat().st_size,
        "rows_scanned": rows_read,
        "rows_written": rows_written,
        "parquet_parts": parts,
        "target": str(target),
        "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    manifest_dir = LAKE_ROOT / "bronze" / "_manifests"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    (manifest_dir / f"{period}.json").write_text(json.dumps(manifest, indent=2))
    log.info("ingested %s: %s rows in %s parts", period, rows_written, parts)
    return 200, manifest
