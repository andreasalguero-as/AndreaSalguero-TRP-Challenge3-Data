"""
validate.py
-----------
Data-quality checks on the raw parquet before any transformation.
Raises ValueError if a critical check fails — Airflow marks the task
as failed and retries according to the DAG's retry settings.
"""

import pandas as pd
import logging

log = logging.getLogger(__name__)

MIN_ROWS       = 1_000
MAX_NULL_PCT   = 0.30
REQUIRED_COLS  = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "passenger_count",
    "PULocationID",
    "DOLocationID",
    "VendorID",
    "payment_type",
    "total_amount",
]


def validate(local_path: str) -> str:
    """
    Load the parquet, run quality checks, return the path on success.
    Raises ValueError with a descriptive message on any failure.
    """
    raise ValueError("Simulated failure for testing") #Delete after error alert testing

    log.info("Loading parquet for validation: %s", local_path)
    df     = pd.read_parquet(local_path)
    errors = []

    # 1. Minimum row count
    if len(df) < MIN_ROWS:
        errors.append(f"Only {len(df):,} rows — expected at least {MIN_ROWS:,}.")

    # 2. Required columns present
    missing = [c for c in REQUIRED_COLS if c not in df.columns]
    if missing:
        errors.append(f"Missing required columns: {missing}")

    # 3. Null percentage
    for col in REQUIRED_COLS:
        if col in df.columns:
            pct = df[col].isnull().mean()
            if pct > MAX_NULL_PCT:
                errors.append(f"Column '{col}' has {pct:.1%} nulls (limit {MAX_NULL_PCT:.0%}).")

    # 4. No negative fares
    if "fare_amount" in df.columns and (df["fare_amount"] < 0).any():
        log.warning(f"{(df['fare_amount'] < 0).sum():,} rows have negative fare_amount — flagged but not blocking.")    

    if errors:
        msg = "Data quality checks FAILED:\n" + "\n".join(f"  • {e}" for e in errors)
        log.error(msg)
        raise ValueError(msg)
             

    log.info("Validation PASSED — %d rows, %d columns.", len(df), len(df.columns))
    return local_path
