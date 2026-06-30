# Schema & Data Quality Rules

## Star Schema (SQLite — `data/nyc_taxi.db`)

### `dim_date`
| Column      | Type    | Description                  |
|-------------|---------|------------------------------|
| date_id     | INTEGER | Auto PK                      |
| date        | TEXT    | ISO date (YYYY-MM-DD), UNIQUE|
| year        | INTEGER |                              |
| month       | INTEGER |                              |
| day         | INTEGER |                              |
| day_of_week | TEXT    | e.g. "Monday"                |
| is_weekend  | INTEGER | 1 = weekend, 0 = weekday     |

### `dim_payment`
| Column              | Type    | Description         |
|---------------------|---------|---------------------|
| payment_type_id     | INTEGER | 1–6 (TLC codes)     |
| payment_description | TEXT    | e.g. "Credit Card"  |

### `fact_trips`
| Column              | Type    | Description                      |
|---------------------|---------|----------------------------------|
| trip_id             | INTEGER | Auto PK                          |
| date_id             | INTEGER | FK → dim_date                    |
| payment_type_id     | INTEGER | FK → dim_payment                 |
| vendor_id           | INTEGER |                                  |
| pickup_location_id  | INTEGER | TLC zone ID                      |
| dropoff_location_id | INTEGER | TLC zone ID                      |
| pickup_hour         | INTEGER | 0–23                             |
| rate_code_desc      | TEXT    | e.g. "Standard Rate"             |
| is_weekend          | INTEGER | 1 / 0                            |
| passenger_count     | INTEGER |                                  |
| trip_distance       | REAL    | miles                            |
| fare_amount         | REAL    | USD                              |
| tip_amount          | REAL    | USD                              |
| total_amount        | REAL    | USD                              |
| trip_duration_min   | REAL    | derived                          |
| speed_mph           | REAL    | derived                          |
| total_per_mile      | REAL    | derived                          |
| partition_year      | INTEGER | Idempotency: delete by partition |
| partition_month     | INTEGER | Idempotency: delete by partition |

### `agg_hourly_trips`
| Column          | Type    | Notes                          |
|-----------------|---------|-------------------------------|
| partition_year  | INTEGER | PK part                       |
| partition_month | INTEGER | PK part                       |
| pickup_hour     | INTEGER | PK part (0–23)                |
| total_trips     | INTEGER |                               |
| avg_fare        | REAL    | USD                           |
| avg_distance    | REAL    | miles                         |
| avg_duration_min| REAL    | minutes                       |
| total_revenue   | REAL    | USD                           |

---

## Data Quality Rules (`modules/validate.py`)

| Rule | Threshold | Failure action |
|------|-----------|----------------|
| Minimum row count | ≥ 1,000 rows | Raise ValueError |
| Required columns present | See list | Raise ValueError |
| Null % per column | ≤ 30 % | Raise ValueError |
| No negative fare_amount | 0 rows | Raise ValueError |

### Required columns (raw names before rename)
`tpep_pickup_datetime`, `tpep_dropoff_datetime`, `trip_distance`,
`fare_amount`, `passenger_count`, `PULocationID`, `DOLocationID`,
`VendorID`, `payment_type`, `total_amount`

### Cleaning rules (`modules/transform.py`)
- `trip_distance > 0`
- `fare_amount > 0`
- `passenger_count > 0`
- `pickup_datetime < dropoff_datetime`
- Dedup on `(pickup_datetime, dropoff_datetime, pickup_location_id, dropoff_location_id, fare_amount)`
