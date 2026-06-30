"""
load.py
-------
Loads the cleaned DataFrames into a local SQLite database.

IDEMPOTENCY:
  - dim_payment / dim_date  → INSERT OR IGNORE (static / accumulating refs)
  - fact_trips              → TRUE UPSERT via a composite natural key:
                               (vendor_id, pickup_datetime, dropoff_datetime,
                                pickup_location_id, dropoff_location_id,
                                payment_type_id)
                               This combination is effectively unique per
                               trip (down to the second), so re-running the
                               load for the same data updates existing rows
                               in place instead of deleting/re-inserting the
                               whole partition.
  - agg_hourly_trips        → delete-then-insert by partition (it has its
                               own natural composite PK already: partition
                               + pickup_hour).
"""

import os
import sqlite3
import pandas as pd
import logging

log = logging.getLogger(__name__)

PAYMENT_MAP = {
    1: "Credit Card", 2: "Cash",    3: "No Charge",
    4: "Dispute",     5: "Unknown", 6: "Voided Trip",
}

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS dim_date (
    date_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    date        TEXT    NOT NULL UNIQUE,
    year        INTEGER NOT NULL,
    month       INTEGER NOT NULL,
    day         INTEGER NOT NULL,
    day_of_week TEXT    NOT NULL,
    is_weekend  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_payment (
    payment_type_id     INTEGER PRIMARY KEY,
    payment_description TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_trips (
    trip_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    date_id             INTEGER REFERENCES dim_date(date_id),
    payment_type_id     INTEGER,
    vendor_id           INTEGER,
    pickup_location_id  INTEGER,
    dropoff_location_id INTEGER,
    pickup_datetime     TEXT,
    dropoff_datetime    TEXT,
    pickup_hour         INTEGER,
    rate_code_desc      TEXT,
    is_weekend          INTEGER,
    passenger_count     INTEGER,
    trip_distance       REAL,
    fare_amount         REAL,
    tip_amount          REAL,
    total_amount        REAL,
    trip_duration_min   REAL,
    speed_mph           REAL,
    total_per_mile      REAL,
    partition_year      INTEGER NOT NULL,
    partition_month     INTEGER NOT NULL,
    UNIQUE (vendor_id, pickup_datetime, dropoff_datetime,
            pickup_location_id, dropoff_location_id, payment_type_id)
);

CREATE TABLE IF NOT EXISTS agg_hourly_trips (
    partition_year   INTEGER NOT NULL,
    partition_month  INTEGER NOT NULL,
    pickup_hour      INTEGER NOT NULL,
    total_trips      INTEGER,
    avg_fare         REAL,
    avg_distance     REAL,
    avg_duration_min REAL,
    total_revenue    REAL,
    PRIMARY KEY (partition_year, partition_month, pickup_hour)
);
"""

# Columns updated on conflict (everything except the unique key itself
# and the auto-increment id)
UPSERT_UPDATE_COLUMNS = [
    "date_id", "pickup_hour", "rate_code_desc", "is_weekend",
    "passenger_count", "trip_distance", "fare_amount", "tip_amount",
    "total_amount", "trip_duration_min", "speed_mph", "total_per_mile",
    "partition_year", "partition_month",
]


def _db_path() -> str:
    try:
        from airflow.models import Variable
        data_dir = Variable.get("NYC_TAXI_DATA_DIR")
    except Exception:
        data_dir = os.path.join(os.path.dirname(__file__), "..", "data")
    os.makedirs(data_dir, exist_ok=True)
    return os.path.join(data_dir, "nyc_taxi.db")


def load(df_clean: pd.DataFrame, agg_by_hour: pd.DataFrame,
         year: int, month: int) -> None:

    db = _db_path()
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA journal_mode=WAL;")

    # Ensure tables exist
    conn.executescript(SCHEMA_SQL)
    conn.commit()

    # Seed dim_payment (idempotent)
    conn.executemany(
        "INSERT OR IGNORE INTO dim_payment VALUES (?, ?)",
        list(PAYMENT_MAP.items()),
    )
    conn.commit()

    # Upsert dim_date
    dates = pd.to_datetime(df_clean["pickup_date"].astype(str)).drop_duplicates()
    conn.executemany(
        "INSERT OR IGNORE INTO dim_date (date,year,month,day,day_of_week,is_weekend) VALUES (?,?,?,?,?,?)",
        [
            (str(d.date()), d.year, d.month, d.day, d.day_name(), int(d.dayofweek >= 5))
            for d in dates
        ],
    )
    conn.commit()

    # Build date_id lookup
    date_map = dict(conn.execute("SELECT date, date_id FROM dim_date").fetchall())

    # ── fact_trips: TRUE UPSERT ────────────────────────────────────────────
    fact = df_clean[[
        "vendor_id", "payment_type", "pickup_location_id", "dropoff_location_id",
        "pickup_datetime", "dropoff_datetime",
        "passenger_count", "trip_distance", "fare_amount", "tip_amount",
        "total_amount", "trip_duration_min", "speed_mph", "total_per_mile",
        "pickup_hour", "pickup_date", "rate_code_desc", "is_weekend",
    ]].copy()
    fact["date_id"]         = df_clean["pickup_date"].astype(str).map(date_map)
    fact["payment_type_id"] = fact.pop("payment_type")
    fact                    = fact.drop(columns=["pickup_date"])
    fact["pickup_datetime"]  = fact["pickup_datetime"].astype(str)
    fact["dropoff_datetime"] = fact["dropoff_datetime"].astype(str)
    fact["partition_year"]   = year
    fact["partition_month"]  = month

    cols = list(fact.columns)
    placeholders = ", ".join(["?"] * len(cols))
    col_names    = ", ".join(cols)
    update_clause = ", ".join(f"{c}=excluded.{c}" for c in UPSERT_UPDATE_COLUMNS)

    upsert_sql = f"""
        INSERT INTO fact_trips ({col_names})
        VALUES ({placeholders})
        ON CONFLICT (vendor_id, pickup_datetime, dropoff_datetime,
                     pickup_location_id, dropoff_location_id, payment_type_id)
        DO UPDATE SET {update_clause}
    """

    rows = [tuple(r) for r in fact.itertuples(index=False, name=None)]
    conn.executemany(upsert_sql, rows)
    conn.commit()
    log.info("fact_trips: upserted %d rows for %d-%02d.", len(rows), year, month)

    # ── agg_hourly_trips: delete-then-insert (already has its own PK) ──────
    conn.execute(
        "DELETE FROM agg_hourly_trips WHERE partition_year=? AND partition_month=?",
        (year, month),
    )
    conn.commit()

    agg = agg_by_hour.copy()
    agg["partition_year"]  = year
    agg["partition_month"] = month
    agg.to_sql("agg_hourly_trips", conn, if_exists="append", index=False)
    log.info("agg_hourly_trips: inserted %d rows.", len(agg))

    conn.close()
    log.info("Load complete. DB: %s", db)
