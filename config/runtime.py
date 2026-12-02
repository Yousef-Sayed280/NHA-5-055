"""Things every command shares: logging, exit codes and the pipeline lock."""

import logging
import os
import signal
import sys
from contextlib import contextmanager

from sqlalchemy import text

from config.database import engine


# Exit codes (documented in docs/OPERATIONS.md; Airflow relies on them)
EXIT_OK = 0
EXIT_FAILED = 1        # error, or an error-level quality check failed
EXIT_SCHEMA = 2        # staging layout does not match the cleansing rules
EXIT_BUSY = 3          # another run holds the lock; nothing was done
EXIT_INTERRUPTED = 130

# Any constant. One lock for ingestion AND pipeline steps.
PIPELINE_LOCK_ID = 727301


class PipelineBusy(RuntimeError):
    """Another run is active."""


def setup_logging():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        stream=sys.stdout,
    )

    # A scheduler stops a task with SIGTERM. Treat it like Ctrl+C, so the
    # current transaction is rolled back and the status is updated.
    def stop(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)


@contextmanager
def pipeline_lock():
    """
    Hold a database lock for the whole block; raise PipelineBusy if taken.

    PostgreSQL releases it by itself when the process dies. AUTOCOMMIT keeps
    the connection from sitting in an open transaction during long loads.
    """
    with engine.connect().execution_options(
        isolation_level="AUTOCOMMIT"
    ) as connection:

        if not connection.execute(
            text("SELECT pg_try_advisory_lock(:key)"), {"key": PIPELINE_LOCK_ID}
        ).scalar_one():
            raise PipelineBusy("Another pipeline run is still in progress.")

        try:
            yield
        finally:
            connection.execute(
                text("SELECT pg_advisory_unlock(:key)"), {"key": PIPELINE_LOCK_ID}
            )
