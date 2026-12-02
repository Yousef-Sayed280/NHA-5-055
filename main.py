"""
CSV -> raw: load the next batches of a CSV file.

    python main.py                  next MAX_BATCHES_PER_RUN batches
    python main.py --rows 50000     next 50,000 rows
    python main.py --file x.csv     another file (own checkpoint)

Every batch is one transaction; a stopped run continues after the last one.
"""

import argparse
import logging
import sys
import time
from pathlib import Path

from config.runtime import (
    EXIT_BUSY, EXIT_FAILED, EXIT_INTERRUPTED, EXIT_OK,
    PipelineBusy, pipeline_lock, setup_logging,
)
from ingestion.csv_reader import HeaderError, read_batches
from ingestion.loader import (
    get_checkpoint, initialize_control, load_batch, update_status,
)


log = logging.getLogger("ingestion")

PROJECT_ROOT = Path(__file__).resolve().parent
FILE_PATH = PROJECT_ROOT / "data" / "healthcare_raw.csv"

# Rows per batch (one transaction each).
BATCH_SIZE = 25_000

# Batches per run of a plain "python main.py" (4 batches = 100,000 rows).
# None = process the whole file in one run.
# Ignored when --rows or --until-row is given.
MAX_BATCHES_PER_RUN = 4


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be 1 or more")
    return number


def parse_args():
    parser = argparse.ArgumentParser(description="Load a CSV into raw.")
    parser.add_argument(
        "--file", type=Path, default=FILE_PATH,
        help="CSV to load. Each file name keeps its own checkpoint.",
    )
    parser.add_argument(
        "--rows", type=positive_int,
        help="Load at most this many NEW rows in this run.",
    )
    parser.add_argument(
        "--until-row", type=positive_int,
        help="Stop after this absolute CSV row.",
    )
    return parser.parse_args()


def get_stop_row(args, checkpoint):
    """Last CSV row of this run, or None for the whole file."""
    limits = []
    if args.rows is not None:
        limits.append(checkpoint + args.rows)
    if args.until_row is not None:
        limits.append(args.until_row)
    if not limits and MAX_BATCHES_PER_RUN is not None:
        limits.append(checkpoint + MAX_BATCHES_PER_RUN * BATCH_SIZE)
    return min(limits) if limits else None


def ingest(args):
    source_file = args.file.name
    initialize_control(source_file)
    checkpoint = get_checkpoint(source_file)
    stop_row = get_stop_row(args, checkpoint)

    log.info("File %s: %s rows already loaded; this run stops at row %s",
             source_file, f"{checkpoint:,}",
             f"{stop_row:,}" if stop_row is not None else "end of file")

    if stop_row is not None and stop_row <= checkpoint:
        log.info("Nothing to load.")
        return

    started = time.monotonic()
    last_row = checkpoint
    update_status(source_file, "running")

    try:
        for start_row, end_row, records in read_batches(
            args.file, checkpoint, BATCH_SIZE, stop_row
        ):
            load_batch(records, source_file, start_row, end_row)
            last_row = end_row

    except KeyboardInterrupt:
        update_status(source_file, "pending")
        raise
    except Exception:
        update_status(source_file, "failed")
        raise

    finished = stop_row is None or last_row < stop_row
    update_status(source_file, "completed" if finished else "pending")

    rows = last_row - checkpoint
    seconds = max(time.monotonic() - started, 0.001)
    log.info("Loaded %s new rows in %.0f s (%s rows/s). %s",
             f"{rows:,}", seconds, f"{rows / seconds:,.0f}",
             "End of file reached." if finished else "Run again to continue.")


def main():
    args = parse_args()
    setup_logging()

    if not args.file.is_file():
        log.error("CSV file not found: %s", args.file)
        return EXIT_FAILED

    try:
        with pipeline_lock():
            ingest(args)
    except PipelineBusy as error:
        log.error("%s", error)
        return EXIT_BUSY
    except HeaderError as error:
        log.error("%s", error)
        return EXIT_FAILED
    except KeyboardInterrupt:
        log.warning("Stopped; saved batches are kept. Run again to continue.")
        return EXIT_INTERRUPTED
    except Exception:
        log.exception("Ingestion failed")
        return EXIT_FAILED

    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
