import argparse
import time
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from config.database import engine
from ingestion.loader import (
    initialize_control,
    get_checkpoint,
    load_batch,
)


# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parent

FILE_PATH = PROJECT_ROOT / "data" / "healthcare_raw.csv"

# Rows per batch (one transaction each).
BATCH_SIZE = 25_000

# Pause between batches. 0 = load as fast as possible.
INTERVAL_SECONDS = 0

# None = process the whole file in one run.
# Use a number (for example 4) only to test a few batches.
MAX_BATCHES_PER_RUN = None


# ==================================================
# 2. UPDATE INGESTION STATUS
# ==================================================

def update_ingestion_status(source_file, status):

    query = text("""
        UPDATE raw.ingestion_control
        SET
            status = :status,
            updated_at = CURRENT_TIMESTAMP
        WHERE source_file = :source_file;
    """)

    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "source_file": source_file,
                "status": status,
            },
        )


# ==================================================
# 3. READ THE CSV, STARTING AFTER THE CHECKPOINT
# ==================================================

def read_batches(checkpoint):
    """
    Yield (start_row, end_row, chunk). Row 1 is the first data row.

    Rows already loaded are skipped by the CSV parser itself
    (skiprows), so resuming at row 8,000,000 does not re-parse
    the first 8,000,000 rows.
    """

    columns = pd.read_csv(
        FILE_PATH,
        nrows=0,
        encoding="utf-8-sig",
    ).columns.tolist()

    reader = pd.read_csv(
        FILE_PATH,
        chunksize=BATCH_SIZE,
        dtype=str,
        keep_default_na=True,
        encoding="utf-8-sig",
        header=None,
        names=columns,
        skiprows=1 + checkpoint,  # header line + rows already loaded
    )

    last_row = checkpoint

    for chunk in reader:

        # Pandas can return one empty chunk when nothing is left to read
        if chunk.empty:
            continue

        start_row = last_row + 1
        last_row += len(chunk)

        yield start_row, last_row, chunk


# ==================================================
# 4. COMMAND-LINE OPTIONS
# ==================================================

def parse_args():
    parser = argparse.ArgumentParser(description="Load the CSV into raw.")
    parser.add_argument(
        "--until-row", type=int, default=None,
        help="Stop after this absolute CSV row (for example 9000000).",
    )
    parser.add_argument(
        "--rows", type=int, default=None,
        help="Load at most this many NEW rows in this run "
             "(for example 1000000 = one day of data).",
    )
    return parser.parse_args()


# ==================================================
# 5. MAIN INGESTION PROCESS
# ==================================================

def main():

    print("=" * 50)
    print("HEALTHCARE DATA INGESTION")
    print("=" * 50)

    # Check whether the CSV exists
    if not FILE_PATH.exists():
        raise FileNotFoundError(
            f"CSV file not found: {FILE_PATH}"
        )

    source_file = FILE_PATH.name

    print(f"Source file: {source_file}")
    print(f"Batch size: {BATCH_SIZE:,}")
    print(f"Interval: {INTERVAL_SECONDS} seconds")

    # Initialize the checkpoint record if necessary
    initialize_control(source_file)

    # Retrieve the last successfully processed row
    checkpoint = get_checkpoint(source_file)

    print(f"Last processed row: {checkpoint:,}")

    # Optional limits for this run
    args = parse_args()
    stop_row = args.until_row

    if args.rows is not None:
        rows_cap = checkpoint + args.rows
        stop_row = rows_cap if stop_row is None else min(stop_row, rows_cap)

    if stop_row is not None:
        print(f"This run stops at row: {stop_row:,}")

        if checkpoint >= stop_row:
            print("Nothing to load: the checkpoint is already at that row.")
            return

    update_ingestion_status(source_file, "running")

    batches_processed = 0
    started = time.monotonic()
    next_run = time.monotonic()

    try:

        for start_row, end_row, chunk in read_batches(checkpoint):

            # Trim the last batch so the run stops exactly at stop_row
            if stop_row is not None and end_row > stop_row:
                chunk = chunk.iloc[: stop_row - start_row + 1]
                end_row = stop_row

            # Optional pause between batches
            if INTERVAL_SECONDS > 0 and batches_processed > 0:

                wait_time = next_run - time.monotonic()

                if wait_time > 0:
                    print(f"Waiting {wait_time:.1f} seconds...")
                    time.sleep(wait_time)

            print(f"\nProcessing rows {start_row:,} to {end_row:,}")

            # Load the batch into PostgreSQL
            load_batch(
                chunk=chunk,
                source_file=source_file,
                start_row=start_row,
                end_row=end_row,
            )

            batches_processed += 1

            elapsed = time.monotonic() - started
            rows_this_run = end_row - checkpoint

            print(
                f"Batch {batches_processed} completed | "
                f"{rows_this_run / elapsed:,.0f} rows/second"
            )

            next_run += INTERVAL_SECONDS

            # Stop when this run's row limit is reached
            if stop_row is not None and end_row >= stop_row:

                print(f"\nReached row {end_row:,}. Run again to continue.")

                update_ingestion_status(source_file, "pending")
                return

            # Stop after the configured number of batches
            if (
                MAX_BATCHES_PER_RUN is not None
                and batches_processed >= MAX_BATCHES_PER_RUN
            ):

                print("\nMaximum batches reached.")
                print("You can run the script again to resume.")

                update_ingestion_status(source_file, "pending")
                return

        # The entire CSV has been processed
        update_ingestion_status(source_file, "completed")

        print("\n" + "=" * 50)
        print("INGESTION COMPLETED SUCCESSFULLY")
        print(f"Total batches in this run: {batches_processed}")
        print("=" * 50)

    except KeyboardInterrupt:

        # Ctrl+C: the current batch is rolled back; safe to resume.
        update_ingestion_status(source_file, "pending")

        print("\nStopped by user. Run the script again to resume.")

    except Exception as error:

        update_ingestion_status(source_file, "failed")

        print("\nINGESTION FAILED")
        print(f"Error: {error}")

        raise


# ==================================================
# 6. EXECUTION
# ==================================================

if __name__ == "__main__":
    main()