"""
Complete ETL runner: raw -> staging -> warehouse -> quality checks.

    python pipeline.py                 full run
    python pipeline.py --checks-only   only reconciliation + data quality

Design (built for millions of rows)
- Each SQL file in sql/warehouse/ reads only rows in (:from_row, :to_row].
- Work is split into chunks (WAREHOUSE_CHUNK_ROWS, default 250,000). Every
  chunk is ONE transaction: load + watermark + log. A crash loses at most
  one chunk and the next run resumes from the last committed chunk.
- Only one run can be active at a time (advisory lock).
- Order: dimensions, then fact_encounters, then the other facts.
"""

import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import text

from config.database import engine
from ingestion.raw_to_staging import transfer_raw_to_staging
from quality_checks import run_quality_checks


SQL_DIR = Path(__file__).resolve().parent / "database" / "warehouse"
CHUNK_ROWS = int(os.getenv("WAREHOUSE_CHUNK_ROWS", "250000"))

# Any constant. Prevents two runs at the same time.
PIPELINE_LOCK_ID = 727301


def utc_now_naive():
    # staging.etl_execution_log uses TIMESTAMP WITHOUT TIME ZONE
    return datetime.now(timezone.utc).replace(tzinfo=None)


def ensure_watermark_table():
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS staging.etl_watermark (
                step_name   VARCHAR(100) PRIMARY KEY,
                last_row    BIGINT      NOT NULL DEFAULT 0,
                updated_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
        """))


def load_order(sql_file):
    """Dimensions first, then fact_encounters, then the other facts."""
    name = re.sub(r"^\d+_", "", sql_file.stem)

    if name.startswith("dim_"):
        group = 0
    elif name == "fact_encounters":
        group = 1
    else:
        group = 2

    return (group, sql_file.stem)


def get_staged_max_row():
    with engine.connect() as connection:
        return connection.execute(text("""
            SELECT COALESCE(MAX(source_row_number), 0)
            FROM staging.stg_healthcare_records;
        """)).scalar_one()


def get_watermark(step_name):
    with engine.connect() as connection:
        value = connection.execute(text("""
            SELECT last_row FROM staging.etl_watermark
            WHERE step_name = :step_name;
        """), {"step_name": step_name}).scalar_one_or_none()

    return value or 0


def write_log(connection, step_name, started_at, status,
              source_rows, inserted_rows, error_message=None):
    connection.execute(text("""
        INSERT INTO staging.etl_execution_log (
            pipeline_name, started_at, completed_at, status,
            source_rows, inserted_rows, error_message
        )
        VALUES (
            :pipeline_name, :started_at, :completed_at, :status,
            :source_rows, :inserted_rows, :error_message
        );
    """), {
        "pipeline_name": step_name,
        "started_at": started_at,
        "completed_at": utc_now_naive(),
        "status": status,
        "source_rows": source_rows,
        "inserted_rows": inserted_rows,
        "error_message": error_message,
    })


def run_step(sql_file, to_row):
    """Run one SQL file chunk by chunk. Returns True if it did any work."""
    step_name = sql_file.stem
    last_row = get_watermark(step_name)

    if last_row >= to_row:
        print(f"[skip] {step_name}: already up to date.")
        return False

    statement = text(sql_file.read_text(encoding="utf-8"))
    total_inserted = 0
    first_row = last_row

    while last_row < to_row:
        chunk_end = min(last_row + CHUNK_ROWS, to_row)
        started_at = utc_now_naive()
        source_rows = chunk_end - last_row

        try:
            with engine.begin() as connection:
                result = connection.execute(
                    statement,
                    {"from_row": last_row, "to_row": chunk_end}
                )
                rows_affected = max(result.rowcount, 0)

                connection.execute(text("""
                    INSERT INTO staging.etl_watermark (step_name, last_row)
                    VALUES (:step_name, :chunk_end)
                    ON CONFLICT (step_name) DO UPDATE
                    SET last_row = EXCLUDED.last_row,
                        updated_at = CURRENT_TIMESTAMP;
                """), {"step_name": step_name, "chunk_end": chunk_end})

                write_log(connection, step_name, started_at,
                          "completed", source_rows, rows_affected)

        except Exception as error:
            # This chunk's transaction was rolled back; log the failure.
            with engine.begin() as connection:
                write_log(connection, step_name, started_at,
                          "failed", source_rows, 0, str(error)[:4000])

            print(f"\n[FAIL] {step_name} at rows ({last_row}, {chunk_end}]: {error}")
            raise

        total_inserted += rows_affected
        last_row = chunk_end
        if sys.stdout.isatty():  # live progress only in a real terminal
            print(f"       {step_name}: {last_row:,}/{to_row:,}", end="\r", flush=True)

    print(f"[ ok ] {step_name}: rows ({first_row:,}, {to_row:,}] -> "
          f"{total_inserted:,} inserted" + " " * 20)
    return True


def run_all():
    ensure_watermark_table()

    # Stage 1: raw -> staging
    transfer_raw_to_staging()

    # Stage 2: staging -> warehouse
    sql_files = sorted(SQL_DIR.glob("*.sql"), key=load_order)

    if not sql_files:
        print(f"No SQL files found in {SQL_DIR}")
        return False

    to_row = get_staged_max_row()
    print(f"\nWarehouse load up to staging row {to_row:,}\n")

    loaded_something = False
    for sql_file in sql_files:
        if run_step(sql_file, to_row):
            loaded_something = True

    return loaded_something


def main():
    checks_only = "--checks-only" in sys.argv
    checks_ok = True

    with engine.connect() as lock_connection:

        got_lock = lock_connection.execute(
            text("SELECT pg_try_advisory_lock(:key)"),
            {"key": PIPELINE_LOCK_ID}
        ).scalar_one()
        lock_connection.commit()

        if not got_lock:
            print("Another pipeline run is still in progress. Exiting.")
            return

        try:
            loaded_something = False if checks_only else run_all()

            # Quality checks scan whole tables, so run them only when
            # new data arrived (or when asked with --checks-only).
            if checks_only or loaded_something:
                checks_ok = run_quality_checks()
            else:
                print("\nNo new data. Skipping quality checks.")

        finally:
            lock_connection.execute(
                text("SELECT pg_advisory_unlock(:key)"),
                {"key": PIPELINE_LOCK_ID}
            )
            lock_connection.commit()

    if not checks_ok:
        sys.exit(1)

    print("\nPipeline finished.")


if __name__ == "__main__":
    main()