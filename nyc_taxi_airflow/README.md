# DE Challenge 3 — NYC Taxi Batch Pipeline with Airflow
### Runs directly on local machine

---

## What this pipeline does

Downloads NYC Yellow Taxi trip data (one Parquet file per month),
validates it, cleans and enriches it, loads it into a local SQLite
star-schema database, and writes a JSON summary report.

**Domain**: NYC Yellow Taxi open data  
**Orchestrator**: Apache Airflow 2.9 (installed locally via pip)  
**Storage**: SQLite file at `data/nyc_taxi.db`  
**Sampling**: only the first 100,000 rows of each month are processed
(`SAMPLE_SIZE` in `modules/extract.py`) to keep runs fast on a laptop.  
**Data lag**: the NYC TLC publishes each month's data ~2 months late.
`extract.py` automatically shifts the requested date back 2 months
(`MONTHS_LAG` in `modules/extract.py`) before downloading, so triggering
a run for the current month correctly fetches the most recent data that
actually exists.

---

## Project structure

```
nyc_taxi_airflow/
├── dags/
│   └── nyc_taxi_pipeline.py   ← Airflow DAG (6 tasks: check_if_done →
│                                  extract → validate → transform → load → publish)
├── modules/
│   ├── extract.py             ← downloads the Parquet file (with 2-month lag + sampling)
│   ├── validate.py            ← data quality checks
│   ├── transform.py           ← cleaning & enrichment (from Challenge 1)
│   ├── load.py                ← loads into SQLite (true upsert on fact_trips)
│   └── publish.py             ← writes JSON report
├── data/                      ← created automatically
│   ├── yellow_tripdata_*.parquet   (full downloaded file)
│   ├── sample_*.parquet            (sampled 100k-row version actually processed)
│   ├── nyc_taxi.db
│   ├── tmp/                   ← inter-task temp files
│   └── reports/               ← output JSON reports
├── logs/                      ← Airflow task logs
├── airflow_home/              ← Airflow config & metadata DB (incl. SMTP settings)
├── setup.sh                   ← one-time installation script
├── activate_airflow.sh        ← activate environment (source this each session)
├── schema_and_quality_rules.md
├── idempotency.md
└── README.md
```

---

## Requirements

- **Python 3.9 – 3.12** (check with `python3 --version`)
- **pip** (usually included with Python)
- ~1 GB free disk space (Airflow + one month of taxi data ≈ 50 MB each)
- Internet access (to download the taxi data)

---

## Installation (one time only)

```bash
# 1. Unzip the project and enter the folder
cd nyc_taxi_airflow

# 2. Run the setup script
bash setup.sh
```

This will:
- Create a Python virtual environment in `.venv/`
- Install Apache Airflow 2.9.1 and dependencies
- Create `airflow_home/` and initialise Airflow's database
- Create an admin user (username: **admin**, password: **admin**)
- Write `activate_airflow.sh` (needed in every new terminal)

---

## How to start the stack

You need **two terminal windows**, both in the project folder.

**Terminal 1 — Web UI:**
```bash
source activate_airflow.sh
airflow webserver
```

**Terminal 2 — Scheduler:**
```bash
source activate_airflow.sh
airflow scheduler
```

Then open **http://localhost:8080** and log in with `admin / admin`.

You should see the `nyc_taxi_pipeline` DAG listed.

---

## How to trigger a manual run

**In the UI:**
1. Click the DAG name `nyc_taxi_pipeline`.
2. Click the ▶ **Trigger DAG** button (top right).
3. Under *"Logical date"* enter `2023-01-01` (processes January 2023).
4. Click **Trigger**.

Watch the tasks turn green one by one: extract → validate → transform → load → publish.

**In a terminal:**
```bash
source activate_airflow.sh
airflow dags trigger nyc_taxi_pipeline --logical-date 2023-01-01T00:00:00
```

---

## How to trigger a backfill

A backfill runs the pipeline for every month in a date range.
Open a terminal and run:

```bash
source activate_airflow.sh

airflow dags backfill nyc_taxi_pipeline \
    --start-date 2023-01-01 \
    --end-date   2023-07-01
```

This processes **January → June 2023** sequentially (one month per run).

**What to expect:**
- Each month downloads its own Parquet file (~50 MB).
- The load step deletes the existing partition before inserting, so
  running the backfill twice produces no duplicates.
- Reports appear in `data/reports/report_2023_01.json` etc.

---

## Email failure alerts (Gmail)

When any task fails, Airflow sends a real email in addition to the
log-based 🚨 alert. This uses Airflow's built-in `email_on_failure`
feature with Gmail SMTP.

### One-time setup

**1. Create a Gmail App Password** (regular passwords don't work with SMTP):
- Go to https://myaccount.google.com/apppasswords
- Enable 2-Step Verification first if you haven't already
- Create an app password named "Airflow" → copy the 16-character code
  (remove spaces, e.g. `abcdefghijklmnop`)

**2. Add SMTP settings to `airflow_home/airflow.cfg`:**
```ini
[smtp]
smtp_host = smtp.gmail.com
smtp_starttls = True
smtp_ssl = False
smtp_port = 587
smtp_mail_from = YOUR_EMAIL@gmail.com
smtp_user = YOUR_EMAIL@gmail.com
smtp_password = YOUR_16_CHAR_APP_PASSWORD
```

**3. Set the recipient address in `dags/nyc_taxi_pipeline.py`:**
```python
default_args = {
    ...
    "email": ["YOUR_EMAIL@gmail.com"],   # ← who receives the alert
    "email_on_failure": True,
    "email_on_retry": False,
}
```

**4. Restart both the webserver and scheduler** so they pick up the new config.

### What you'll receive

Airflow sends a formatted email containing the DAG name, task name,
execution date, and a link back to the failed task's log — in addition
to the `on_failure_callback` 🚨 line that still gets written to the
task log itself. Both fire from the same failure event.

---

## How to simulate a failure and observe the alert

**Option A — force the validate task to fail:**

Open `modules/validate.py` and add this at the very top of the
`validate()` function:
```python
raise ValueError("Simulated failure for testing")
```
Save the file, then trigger a run. The `validate` task turns red in the
UI, an email is sent to the configured address, and the 🚨 line appears
in the task log (UI → DAG → click the red task box → **Log** tab).

Remove the line afterwards to restore normal operation.

**Option B — trigger with a date Airflow already processed:**
```bash
airflow dags trigger nyc_taxi_pipeline --exec-date 1999-01-01T00:00:00
```
The extract task fails (the source URL returns a 404) → both the email
and the log alert fire.

To also send Slack alerts, open `dags/nyc_taxi_pipeline.py` and uncomment
the Slack `requests.post(...)` block inside `on_failure_callback`.

---

## Architecture overview

```
NYC TLC (public S3)
        │  Parquet file (~50 MB / month, fetched 2 months behind logical_date)
        ▼
  [check_if_done]  Skip entire pipeline if this partition is already loaded
        │
        ▼
  [extract]       Download full file → sample to 100k rows → cache locally
        │
        ▼
  [validate]      Row count, null %, required columns, negative fares (warn only)
        │
        ▼
  [transform]     Rename → cast types → cleanse → deduplicate → derive cols → aggregate
        │
        ▼
  [load]          fact_trips: UPSERT on composite key (vendor, pickup/dropoff
                  datetime, pickup/dropoff zone, payment type)
                  agg_hourly_trips: DELETE partition → INSERT
        │
        ▼
  [publish]       Write data/reports/report_YYYY_MM.json

  On any failure → on_failure_callback (🚨 log) + email_on_failure (real email)
```

---

## Known limitations & what would change in production

| Local setup | Production equivalent |
|---|---|
| SQLite (single writer) | PostgreSQL / BigQuery / Snowflake |
| Local Parquet files | S3 / GCS bucket |
| Alert = log line + Gmail email | Slack webhook / PagerDuty + email |
| Gmail App Password in plaintext config | Airflow Secrets Backend (Vault / AWS SSM) |
| SequentialExecutor (one task at a time) | CeleryExecutor / KubernetesExecutor |
| `admin/admin` password | Proper IAM / SSO |
| 100k-row sample per month | Full monthly volume (~3M rows) |

---

## Reflection

### What was harder than expected moving from notebook to orchestrated pipeline?

Sharing data between tasks. In a Colab notebook you use plain Python
variables. In Airflow each task runs in its own process, so you need
XCom (for small values like a file path) or intermediate Parquet files
(for large DataFrames). Once you understand *why* that pattern exists
it makes sense, but it was the biggest mental shift.

### How idempotency changed how you thought about the load step

The original notebook started with `DROP TABLE IF EXISTS` — fine for
exploration, catastrophic in a scheduler (a retry would wipe months of
data). Switching to `CREATE TABLE IF NOT EXISTS` plus a
partition-scoped `DELETE`→`INSERT` made every re-run deterministic
and safe.

### What the Airflow UI revealed that a plain script couldn't

A failed task turns red instantly. The retry counter, exact exception,
and full log are one click away. With a plain script you'd hunt through
print statements or miss the failure entirely if it happened overnight.

### Would you choose Airflow again?

For monthly batch jobs with clear task dependencies — yes. The DAG
syntax, built-in retry/backfill, and UI make it a strong default. For
event-driven or streaming workloads, Prefect or Dagster would be worth
evaluating because of their lower-boilerplate Python APIs.