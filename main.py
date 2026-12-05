"""
PostgreSQL source.surgical_encounters_raw -> raw.healthcare_records.

Reads only rows with source_id greater than the last saved checkpoint,
committing each 25,000-row batch atomically.
"""

import argparse
import logging
import sys
import time

from sqlalchemy import text

from config.database import engine
from config.runtime import (
    EXIT_BUSY, EXIT_FAILED, EXIT_INTERRUPTED, EXIT_OK,
    PipelineBusy, pipeline_lock, setup_logging,
)
from ingestion.loader import (
    get_checkpoint, initialize_control, load_batch, update_status,
)

log = logging.getLogger("ingestion")

SOURCE_NAME = "source.surgical_encounters_raw"
BATCH_SIZE = 25_000
MAX_BATCHES_PER_RUN = None  # Drain all pending rows in 25,000-row atomic batches


def parse_args():
    parser = argparse.ArgumentParser(description="Load new DB source rows into raw.")
    parser.add_argument("--rows", type=int, default=None, help="Optional cap on new rows for this run.")
    return parser.parse_args()


def fetch_db_batches(checkpoint, batch_size, max_rows=None):
    current = checkpoint
    remaining = max_rows
    while True:
        limit = batch_size if remaining is None else min(batch_size, remaining)
        if limit <= 0:
            break
        with engine.connect() as conn:
            rows = conn.execute(text(f"""
                SELECT source_id, (to_jsonb(s) - 'source_id') AS payload
                FROM {SOURCE_NAME} s
                WHERE source_id > :checkpoint
                ORDER BY source_id ASC
                LIMIT :limit
            """), {"checkpoint": current, "limit": limit}).all()

        if not rows:
            break

        start_id = rows[0].source_id
        end_id = rows[-1].source_id
        yield start_id, end_id, [r.payload for r in rows]

        current = end_id
        if remaining is not None:
            remaining -= len(rows)


def ingest(args):
    initialize_control(SOURCE_NAME)
    checkpoint = get_checkpoint(SOURCE_NAME)
    max_rows = args.rows if args.rows is not None else (
        None if MAX_BATCHES_PER_RUN is None else MAX_BATCHES_PER_RUN * BATCH_SIZE
    )

    log.info("Source %s: checkpoint at source_id %s", SOURCE_NAME, f"{checkpoint:,}")
    started = time.monotonic()
    last_id = checkpoint
    total_loaded = 0
    update_status(SOURCE_NAME, "running")

    try:
        for start_id, end_id, records in fetch_db_batches(checkpoint, BATCH_SIZE, max_rows):
            load_batch(records, SOURCE_NAME, start_id, end_id)
            last_id = end_id
            total_loaded += len(records)
    except KeyboardInterrupt:
        update_status(SOURCE_NAME, "pending")
        raise
    except Exception:
        update_status(SOURCE_NAME, "failed")
        raise

    update_status(SOURCE_NAME, "completed")
    seconds = max(time.monotonic() - started, 0.001)
    log.info(
        "Loaded %s new rows (up to source_id %s) in %.1f s (%s rows/s).",
        f"{total_loaded:,}", f"{last_id:,}", seconds, f"{total_loaded / seconds:,.0f}",
    )


def main():
    args = parse_args()
    setup_logging()
    try:
        with pipeline_lock():
            ingest(args)
    except PipelineBusy as error:
        log.error("%s", error)
        return EXIT_BUSY
    except KeyboardInterrupt:
        log.warning("Stopped; committed batches are kept.")
        return EXIT_INTERRUPTED
    except Exception:
        log.exception("Database ingestion failed")
        return EXIT_FAILED
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
