"""
extract.py
----------
Downloads the NYC Yellow Taxi parquet file for a given year/month.
Saves it to <project>/data/  (next to the dags/ folder).

DATA LAG: the NYC TLC publishes each month's data with roughly a
2-month delay. So when the DAG's logical_date is, say, June 2026,
the actual file we need to fetch is from April 2026. This offset
is applied inside extract() via MONTHS_LAG.

Idempotent:
  - If the full parquet already exists, the download is skipped.
  - If the sampled file already exists, sampling is skipped.

SAMPLE_SIZE: only the first N rows are kept so the pipeline is fast
on a laptop. Set to None to process the full file.
"""

import os
import urllib.request
import logging
import pandas as pd
from dateutil.relativedelta import relativedelta
from datetime import date

log = logging.getLogger(__name__)

BASE_URL    = "https://d37ci6vzurychx.cloudfront.net/trip-data"
SAMPLE_SIZE = 100_000   # change to 1_000_000 or None for full data
MONTHS_LAG  = 2          # how many months back (TLC publish delay)


def _data_dir() -> str:
    try:
        from airflow.models import Variable
        return Variable.get("NYC_TAXI_DATA_DIR")
    except Exception:
        return os.path.join(os.path.dirname(__file__), "..", "data")


def extract(year: int, month: int) -> str:
    """
    Download the parquet for (year, month) shifted back by MONTHS_LAG
    months, then save a sampled version. Returns the path of the
    sampled file.

    Example: extract(2026, 6) with MONTHS_LAG=2 actually fetches
    yellow_tripdata_2026-04.parquet, because TLC hasn't published
    June's data yet.
    """
    # Shift the requested date back by MONTHS_LAG months
    target_date = date(year, month, 1) - relativedelta(months=MONTHS_LAG)
    fetch_year, fetch_month = target_date.year, target_date.month

    log.info(
        "Requested %d-%02d → applying %d-month lag → fetching %d-%02d",
        year, month, MONTHS_LAG, fetch_year, fetch_month,
    )

    data_dir = _data_dir()
    os.makedirs(data_dir, exist_ok=True)

    filename      = f"yellow_tripdata_{fetch_year}-{fetch_month:02d}.parquet"
    raw_path      = os.path.join(data_dir, filename)
    sampled_path  = os.path.join(data_dir, f"sample_{fetch_year}-{fetch_month:02d}.parquet")
    url           = f"{BASE_URL}/{filename}"

    # 1. Download raw file (skip if already on disk)
    if os.path.exists(raw_path):
        log.info("Raw file already exists, skipping download: %s", raw_path)
    else:
        log.info("Downloading %s …", url)
        urllib.request.urlretrieve(url, raw_path)
        log.info("Saved raw file: %s", raw_path)

    # 2. Sample and save (skip if already done)
    if os.path.exists(sampled_path):
        log.info("Sampled file already exists, skipping sampling: %s", sampled_path)
    else:
        log.info("Sampling %s rows from raw file …",
                 f"{SAMPLE_SIZE:,}" if SAMPLE_SIZE else "ALL")
        df = pd.read_parquet(raw_path)
        if SAMPLE_SIZE and len(df) > SAMPLE_SIZE:
            df = df.head(SAMPLE_SIZE)
            log.info("Sampled down to %d rows.", len(df))
        df.to_parquet(sampled_path, index=False)
        log.info("Sampled file saved: %s", sampled_path)

    return sampled_path
