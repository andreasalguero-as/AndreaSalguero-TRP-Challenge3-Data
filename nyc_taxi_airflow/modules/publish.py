"""
publish.py
----------
Reads the aggregated data and writes a JSON summary report to data/reports/.
In production this would push to S3, a dashboard API, or send an email.
"""

import json
import os
import sqlite3
import logging
from datetime import datetime

log = logging.getLogger(__name__)


def _paths() -> tuple[str, str]:
    try:
        from airflow.models import Variable
        data_dir = Variable.get("NYC_TAXI_DATA_DIR")
    except Exception:
        data_dir = os.path.join(os.path.dirname(__file__), "..", "data")
    db_path      = os.path.join(data_dir, "nyc_taxi.db")
    reports_dir  = os.path.join(data_dir, "reports")
    return db_path, reports_dir


def publish(year: int, month: int) -> str:
    db_path, reports_dir = _paths()
    os.makedirs(reports_dir, exist_ok=True)

    conn = sqlite3.connect(db_path)

    summary = conn.execute("""
        SELECT COUNT(*), ROUND(SUM(total_amount),2),
               ROUND(AVG(fare_amount),2), ROUND(AVG(trip_distance),2),
               ROUND(AVG(trip_duration_min),2)
        FROM fact_trips
        WHERE partition_year=? AND partition_month=?
    """, (year, month)).fetchone()

    top_hours = conn.execute("""
        SELECT pickup_hour, total_trips, total_revenue
        FROM agg_hourly_trips
        WHERE partition_year=? AND partition_month=?
        ORDER BY total_trips DESC LIMIT 5
    """, (year, month)).fetchall()

    conn.close()

    report = {
        "partition":    f"{year}-{month:02d}",
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "summary": {
            "total_trips":        summary[0],
            "total_revenue_usd":  summary[1],
            "avg_fare_usd":       summary[2],
            "avg_distance_miles": summary[3],
            "avg_duration_min":   summary[4],
        },
        "top_5_peak_hours": [
            {"pickup_hour": r[0], "total_trips": r[1], "total_revenue_usd": r[2]}
            for r in top_hours
        ],
    }

    out = os.path.join(reports_dir, f"report_{year}_{month:02d}.json")
    with open(out, "w") as f:
        json.dump(report, f, indent=2)

    log.info("Report written: %s", out)
    return out
