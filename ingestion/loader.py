"""Write CSV batches into the raw layer and keep the load checkpoint."""

import json
from psycopg.types.json import Jsonb
import logging

from sqlalchemy import text

from config.database import engine


log = logging.getLogger("ingestion")


def initialize_control(source_file):
    """Create the tracking record of a source file if it does not exist."""
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO raw.ingestion_control (source_file)
            VALUES (:source_file)
            ON CONFLICT (source_file) DO NOTHING;
        """), {"source_file": source_file})


def get_checkpoint(source_file):
    """Last CSV row that was loaded successfully."""
    with engine.connect() as connection:
        return connection.execute(text("""
            SELECT last_processed_row
            FROM raw.ingestion_control
            WHERE source_file = :source_file;
        """), {"source_file": source_file}).scalar_one()


def update_status(source_file, status):
    with engine.begin() as connection:
        connection.execute(text("""
            UPDATE raw.ingestion_control
            SET status = :status, updated_at = CURRENT_TIMESTAMP
            WHERE source_file = :source_file;
        """), {"source_file": source_file, "status": status})


def load_batch(records, source_file, start_row, end_row):
    """
    Load one batch. The rows, the batch record and the checkpoint are saved
    in ONE transaction: either all of them or none.
    """
    try:
        with engine.begin() as connection:

            batch_id = connection.execute(text("""
                INSERT INTO raw.ingestion_batches
                    (source_file, start_row, end_row, rows_loaded, status)
                VALUES (:source_file, :start_row, :end_row, 0, 'processing')
                RETURNING batch_id;
            """), {
                "source_file": source_file,
                "start_row": start_row,
                "end_row": end_row,
            }).scalar_one()

            # COPY into a temporary table, then ON CONFLICT DO NOTHING, so a
            # repeated batch never creates duplicates.
            connection.execute(text("""
                CREATE TEMP TABLE tmp_raw_batch (
                    source_row_number BIGINT,
                    payload           JSONB
                ) ON COMMIT DROP;
            """))

            with connection.connection.driver_connection.cursor() as cursor:
                with cursor.copy(
                    "COPY tmp_raw_batch (source_row_number, payload) FROM STDIN WITH (FORMAT BINARY)"
                ) as copy:
                    copy.set_types(["int8", "jsonb"])
                    for row_number, record in enumerate(records, start=start_row):
                        copy.write_row((row_number, Jsonb(record)))

            inserted = max(connection.execute(text("""
                INSERT INTO raw.healthcare_records
                    (source_file, source_row_number, batch_id, payload)
                SELECT :source_file, source_row_number, :batch_id, payload
                FROM tmp_raw_batch
                ORDER BY source_row_number
                ON CONFLICT (source_file, source_row_number) DO NOTHING;
            """), {"source_file": source_file, "batch_id": batch_id}).rowcount, 0)

            connection.execute(text("""
                UPDATE raw.ingestion_batches
                SET rows_loaded = :rows, status = 'completed',
                    completed_at = clock_timestamp()
                WHERE batch_id = :batch_id;
            """), {"rows": inserted, "batch_id": batch_id})

            connection.execute(text("""
                UPDATE raw.ingestion_control
                SET last_processed_row = :end_row,
                    total_rows_loaded = total_rows_loaded + :rows,
                    status = 'running',
                    updated_at = CURRENT_TIMESTAMP
                WHERE source_file = :source_file;
            """), {
                "end_row": end_row,
                "rows": inserted,
                "source_file": source_file,
            })

    except Exception as error:
        # The batch was rolled back; record the failure separately.
        with engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO raw.ingestion_batches (
                    source_file, start_row, end_row, rows_loaded, status,
                    completed_at, error_message
                )
                VALUES (
                    :source_file, :start_row, :end_row, 0, 'failed',
                    CURRENT_TIMESTAMP, :error_message
                );
            """), {
                "source_file": source_file,
                "start_row": start_row,
                "end_row": end_row,
                "error_message": str(error)[:4000],
            })
        raise

    log.info("Batch %s saved: rows %s-%s, inserted %s",
             batch_id, f"{start_row:,}", f"{end_row:,}", f"{inserted:,}")
    return inserted
