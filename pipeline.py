"""
Complete ETL runner: raw -> staging (cleansing) -> warehouse -> quality checks.

    python pipeline.py                    full run (staging + warehouse + checks)
    python pipeline.py --step staging     raw -> staging only
    python pipeline.py --step warehouse   staging -> warehouse only
                                          (= --step dimensions, then --step facts)
    python pipeline.py --step checks      reconciliation + data quality only
    python pipeline.py --rebuild          empty staging + warehouse and rebuild
                                          them from raw (the CSV is not re-read)

Design (built for millions of rows)
- Every run first applies database/init/*.sql (idempotent), so new
  functions / tables reach existing databases automatically.
- Staging rows get an increasing staging_id. Each SQL file in
  database/warehouse/ reads only rows in (:from_id, :to_id] and keeps its own
  watermark, so several source files can be loaded one after another.
- Work is split into chunks (WAREHOUSE_CHUNK_ROWS, default 250,000). Every
  chunk is ONE transaction: load + watermark + log. A crash loses at most
  one chunk and the next run resumes from the last committed chunk.
- Only one run can be active at a time (advisory lock).
- Order: dimensions, then fact_encounters, then the other facts.
"""

import argparse
import logging
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import text

from config.database import engine
from config.runtime import (
    EXIT_BUSY, EXIT_FAILED, EXIT_INTERRUPTED, EXIT_OK, EXIT_SCHEMA,
    PipelineBusy, pipeline_lock, setup_logging,
)
from ingestion.cleansing_rules import expected_staging_types
from ingestion.raw_to_staging import transfer_raw_to_staging
from quality_checks import run_quality_checks


PROJECT_ROOT = Path(__file__).resolve().parent
# Applied in name order: 01_schema.sql, 02_marts.sql, ...
SCHEMA_DIR = PROJECT_ROOT / "database" / "init"
SQL_DIR = PROJECT_ROOT / "database" / "warehouse"
CHUNK_ROWS = int(os.getenv("WAREHOUSE_CHUNK_ROWS", "250000"))

log = logging.getLogger("pipeline")


class SchemaError(RuntimeError):
    pass


def utc_now_naive():
    # staging.etl_execution_log uses TIMESTAMP WITHOUT TIME ZONE
    return datetime.now(timezone.utc).replace(tzinfo=None)


# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------

def get_staging_columns(connection):
    return dict(connection.execute(text("""
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = 'staging'
          AND table_name = 'stg_healthcare_records';
    """)).all())


def ensure_schema():
    """Apply database/init/*.sql and check the staging table matches the rules."""
    with engine.begin() as connection:

        existing = get_staging_columns(connection)
        if existing and "staging_id" not in existing:
            raise SchemaError(
                "staging.stg_healthcare_records still has the old all-TEXT "
                "layout (no cleansing).\nRun once:  python pipeline.py --rebuild"
                "\n(rebuilds staging + warehouse from raw; the CSV is not re-read)"
            )

        # Plain psycopg execute (no parameters): runs the whole multi-statement
        # file as-is, without SQLAlchemy treating ':' as bind parameters.
        for schema_file in sorted(SCHEMA_DIR.glob("*.sql")):
            connection.connection.driver_connection.execute(
                schema_file.read_text(encoding="utf-8")
            )

        actual = get_staging_columns(connection)

    mismatches = [
        f"{name}: table has {actual.get(name, 'no column')}, rules expect {expected}"
        for name, expected in expected_staging_types().items()
        if actual.get(name) != expected
    ]
    if mismatches:
        raise SchemaError(
            "Staging table does not match ingestion/cleansing_rules.py:\n  "
            + "\n  ".join(mismatches)
            + "\nFix database/init/01_schema.sql or the rules, then run "
              "python pipeline.py --rebuild"
        )


def rebuild():
    """Drop staging, empty the warehouse, reset watermarks. Raw is kept."""
    log.info("REBUILD: dropping staging rows and emptying the warehouse "
          "(raw layer is kept)...")

    with engine.begin() as connection:
        connection.execute(text(
            "DROP TABLE IF EXISTS staging.stg_healthcare_records;"
        ))

        warehouse_tables = connection.execute(text("""
            SELECT string_agg(format('%I.%I', schemaname, tablename), ', ')
            FROM pg_tables
            WHERE schemaname = 'warehouse';
        """)).scalar_one()

        if warehouse_tables:
            connection.execute(text(
                f"TRUNCATE {warehouse_tables} RESTART IDENTITY;"
            ))

        if connection.execute(text(
            "SELECT to_regclass('staging.etl_watermark')"
        )).scalar_one():
            connection.execute(text("DELETE FROM staging.etl_watermark;"))


# --------------------------------------------------------------------------
# Warehouse
# --------------------------------------------------------------------------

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


def get_staged_max_id():
    with engine.connect() as connection:
        return connection.execute(text("""
            SELECT COALESCE(MAX(staging_id), 0)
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


def run_step(sql_file, to_id):
    """Run one SQL file chunk by chunk. Returns True if it did any work."""
    step_name = sql_file.stem
    last_id = get_watermark(step_name)

    if last_id >= to_id:
        log.info(f"[skip] {step_name}: already up to date.")
        return False

    statement = text(sql_file.read_text(encoding="utf-8"))
    total_affected = 0
    first_id = last_id

    while last_id < to_id:
        chunk_end = min(last_id + CHUNK_ROWS, to_id)
        started_at = utc_now_naive()
        source_rows = chunk_end - last_id

        try:
            with engine.begin() as connection:
                result = connection.execute(
                    statement,
                    {"from_id": last_id, "to_id": chunk_end}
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

            log.error(f"[FAIL] {step_name} at staging_id ({last_id}, {chunk_end}]: {error}")
            raise

        total_affected += rows_affected
        last_id = chunk_end

    log.info(f"[ ok ] {step_name}: staging_id ({first_id:,}, {to_id:,}] -> "
          f"{total_affected:,} inserted/updated")
    return True


def run_warehouse(part="warehouse"):
    """
    Staging -> warehouse. part: "dimensions", "facts" or "warehouse" (both).
    Returns True if it did any work.
    """
    sql_files = [
        f for f in sorted(SQL_DIR.glob("*.sql"), key=load_order)
        if part == "warehouse" or f.stem.startswith("dim_") == (part == "dimensions")
    ]

    if not sql_files:
        log.info(f"No SQL files found in {SQL_DIR}")
        return False

    to_id = get_staged_max_id()
    if part == "facts":
        # Never load facts for rows whose dimensions are not loaded yet:
        # their keys would silently become NULL / unknown.
        to_id = min([to_id] + [
            get_watermark(f.stem) for f in SQL_DIR.glob("dim_*.sql")
        ])
    log.info(f"Warehouse load up to staging_id {to_id:,}")

    loaded_something = False
    for sql_file in sql_files:
        if run_step(sql_file, to_id):
            loaded_something = True

    return loaded_something


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(description="Run the ETL pipeline.")
    parser.add_argument(
        "--step",
        choices=["all", "staging", "warehouse", "dimensions", "facts", "checks"],
        default="all",
        help="all = staging + warehouse + checks (default). "
             "Airflow runs each step as its own task.",
    )
    parser.add_argument(
        "--checks-only", action="store_true",
        help="Same as --step checks (kept for old commands).",
    )
    parser.add_argument(
        "--rebuild", action="store_true",
        help="Drop staging and empty the warehouse, then rebuild both from "
             "raw (use after changing cleansing rules). Implies --step all.",
    )
    args = parser.parse_args()
    if args.checks_only:
        args.step = "checks"
    if args.rebuild:
        args.step = "all"
    return args


def run(args):
    """Run the requested step(s). Returns True when no error check failed."""
    step = args.step

    if args.rebuild:
        rebuild()

    ensure_schema()

    if step in ("all", "staging"):
        transfer_raw_to_staging()

    loaded_something = False
    if step in ("all", "warehouse", "dimensions", "facts"):
        loaded_something = run_warehouse(
            "warehouse" if step == "all" else step)

    # Quality checks scan whole tables. In a full run, skip them when nothing
    # new arrived; "--step checks" always runs them.
    if step == "checks" or (step == "all" and loaded_something):
        return run_quality_checks()
    if step == "all":
        log.info("No new data. Skipping quality checks.")
    return True


def main():
    args = parse_args()
    setup_logging()

    try:
        with pipeline_lock():
            checks_ok = run(args)
    except PipelineBusy as error:
        log.error("%s", error)
        return EXIT_BUSY
    except SchemaError as error:
        log.error("%s", error)
        return EXIT_SCHEMA
    except KeyboardInterrupt:
        log.warning("Stopped; committed chunks are kept. Run again to continue.")
        return EXIT_INTERRUPTED
    except Exception:
        log.exception("Pipeline failed")
        return EXIT_FAILED

    if not checks_ok:
        return EXIT_FAILED

    log.info("Pipeline finished (step: %s).", args.step)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
