"""
Raw -> staging: cleanse and type every new raw row.

Rules: ingestion/cleansing_rules.py. Work is incremental per source file
and done in chunks; each chunk is one transaction, so a failed run resumes
from the last committed chunk.
"""

import logging

from sqlalchemy import text

from config.database import engine
from ingestion.cleansing_rules import build_staging_insert_sql


log = logging.getLogger("staging")

# Rows cleansed per transaction
STAGING_CHUNK_SIZE = 20_000


def transfer_raw_to_staging():

    log.info("Starting incremental Raw to Staging transfer (with cleansing)...")

    insert_sql = text(build_staging_insert_sql())

    # Source files known to the raw layer (tiny table, one row per file)
    with engine.connect() as connection:
        source_files = connection.execute(text("""
            SELECT source_file
            FROM raw.ingestion_control
            ORDER BY source_file;
        """)).scalars().all()

    total_inserted = 0

    for source_file in source_files:

        with engine.connect() as connection:

            # Both lookups use the (source_file, source_row_number) unique
            # indexes, so they are index lookups, not table scans.
            staged_max = connection.execute(text("""
                SELECT COALESCE(MAX(source_row_number), 0)
                FROM staging.stg_healthcare_records
                WHERE source_file = :source_file;
            """), {"source_file": source_file}).scalar_one()

            raw_max = connection.execute(text("""
                SELECT COALESCE(MAX(source_row_number), 0)
                FROM raw.healthcare_records
                WHERE source_file = :source_file;
            """), {"source_file": source_file}).scalar_one()

        if raw_max <= staged_max:
            log.info(f"{source_file}: staging is up to date.")
            continue

        log.info(f"{source_file}: cleansing rows {staged_max + 1:,} to {raw_max:,}")

        range_start = staged_max

        while range_start < raw_max:

            range_end = min(range_start + STAGING_CHUNK_SIZE, raw_max)

            with engine.begin() as connection:
                result = connection.execute(insert_sql, {
                    "source_file": source_file,
                    "range_start": range_start,
                    "range_end": range_end,
                })

                inserted = max(result.rowcount, 0)

                status_counts = dict(connection.execute(text("""
                    SELECT dq_status, COUNT(*)
                    FROM staging.stg_healthcare_records
                    WHERE source_file = :source_file
                      AND source_row_number > :range_start
                      AND source_row_number <= :range_end
                    GROUP BY dq_status;
                """), {
                    "source_file": source_file,
                    "range_start": range_start,
                    "range_end": range_end,
                }).all())

            total_inserted += inserted

            log.info(
                f"  Chunk ({range_start:,}, {range_end:,}] | "
                f"inserted {inserted:,} | "
                f"clean {status_counts.get('clean', 0):,}, "
                f"warning {status_counts.get('warning', 0):,}, "
                f"rejected {status_counts.get('rejected', 0):,}"
            )

            range_start = range_end

    log.info(f"Raw to Staging completed. Total rows inserted: {total_inserted:,}")

