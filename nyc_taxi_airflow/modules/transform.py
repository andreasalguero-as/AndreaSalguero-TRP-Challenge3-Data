"""
transform.py
------------
All cleaning and enrichment logic from Challenge 1, refactored into
a single importable function.
"""

import pandas as pd
import numpy as np
import logging
from typing import Tuple

log = logging.getLogger(__name__)

RENAME_MAP = {
    "tpep_pickup_datetime":  "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "RatecodeID":            "rate_code_id",
    "PULocationID":          "pickup_location_id",
    "DOLocationID":          "dropoff_location_id",
    "VendorID":              "vendor_id",
}

RATE_MAP = {
    1: "Standard Rate", 2: "JFK",    3: "Newark",
    4: "Nassau/Westchester", 5: "Negotiated Fare", 6: "Group Ride",
}


def transform(local_path: str) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Read parquet → clean → enrich → aggregate.
    Returns (df_clean, agg_by_hour).
    """
    log.info("Reading parquet: %s", local_path)
    df = pd.read_parquet(local_path)

    # A. Rename
    df = df.rename(columns=RENAME_MAP)

    # B. Types
    df["pickup_datetime"]  = pd.to_datetime(df["pickup_datetime"])
    df["dropoff_datetime"] = pd.to_datetime(df["dropoff_datetime"])
    for col in ["vendor_id", "passenger_count", "payment_type", "rate_code_id"]:
        if col in df.columns:
            df[col] = df[col].astype("Int64")

    # C. Cleansing
    before = len(df)
    df = df[df["trip_distance"]   > 0]
    df = df[df["fare_amount"]     > 0]
    df = df[df["passenger_count"] > 0]
    df = df[df["pickup_datetime"] < df["dropoff_datetime"]]
    log.info("Cleansing: removed %d rows, kept %d.", before - len(df), len(df))

    # D. Deduplication
    before = len(df)
    df = df.drop_duplicates(subset=[
        "pickup_datetime", "dropoff_datetime",
        "pickup_location_id", "dropoff_location_id", "fare_amount",
    ]).reset_index(drop=True)
    log.info("Deduplication: removed %d rows.", before - len(df))

    # E. Derived columns
    df["trip_duration_min"] = (
        (df["dropoff_datetime"] - df["pickup_datetime"]).dt.total_seconds() / 60
    ).round(2)
    df["speed_mph"]      = (df["trip_distance"] / (df["trip_duration_min"] / 60)
                            ).replace([np.inf, -np.inf], np.nan).round(2)
    df["total_per_mile"] = (df["total_amount"] / df["trip_distance"].replace(0, np.nan)
                            ).round(2)
    df["pickup_hour"]    = df["pickup_datetime"].dt.hour
    df["pickup_date"]    = df["pickup_datetime"].dt.date
    df["rate_code_desc"] = df["rate_code_id"].map(RATE_MAP).fillna("Unknown")
    df["is_weekend"]     = (df["pickup_datetime"].dt.dayofweek >= 5).astype(int)
    log.info("Derived columns added.")

    # F. Hourly aggregation
    agg_by_hour = (
        df.groupby("pickup_hour")
        .agg(
            total_trips      = ("vendor_id",        "count"),
            avg_fare         = ("fare_amount",       "mean"),
            avg_distance     = ("trip_distance",     "mean"),
            avg_duration_min = ("trip_duration_min", "mean"),
            total_revenue    = ("total_amount",      "sum"),
        )
        .round(2)
        .reset_index()
    )
    log.info("Hourly aggregation: %d rows.", len(agg_by_hour))

    return df, agg_by_hour
