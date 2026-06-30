# Idempotency Documentation

## What is idempotency?

Running a pipeline task **multiple times** for the same date produces
**exactly the same result** as running it once. No duplicates, no
missing data.

This matters because Airflow retries failed tasks automatically, and
backfills re-run past months — both must be safe.

---

## Strategy: Delete-then-Insert (partition)

Every row in `fact_trips` and `agg_hourly_trips` carries two extra
columns: `partition_year` and `partition_month`.

Before inserting, the `load` task runs:

```sql
DELETE FROM fact_trips
WHERE partition_year = 2023 AND partition_month = 1;

DELETE FROM agg_hourly_trips
WHERE partition_year = 2023 AND partition_month = 1;
```

Then inserts the fresh data.

### What happens when load runs twice for January 2023?

| Step | State |
|------|-------|
| Run 1 → DELETE | 0 rows for Jan 2023 (none yet) |
| Run 1 → INSERT | 2.9M rows added |
| Run 2 → DELETE | Those 2.9M rows removed |
| Run 2 → INSERT | Same 2.9M rows added again |

**End result is identical.** ✅

---

## Dimension tables

- `dim_payment` → `INSERT OR IGNORE` (6 static rows, safe to re-run)
- `dim_date` → `INSERT OR IGNORE` (dates accumulate, never duplicate)

---

## Extract idempotency

`extract.py` checks `os.path.exists(local_path)` before downloading.
If the Parquet file is already on disk, the download is skipped.

## Publish idempotency

`publish.py` overwrites the report file (`open(..., "w")`).
Running twice writes the same JSON file — no side effects.
