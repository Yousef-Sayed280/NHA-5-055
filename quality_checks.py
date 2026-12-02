"""
Reconciliation and data quality checks.

Each check is one SQL query that returns ONE number: how many bad rows
(0 = pass). Results are stored in staging.data_quality_results.
severity 'error' = the pipeline reports failure (exit code 1)
severity 'warn'  = reported, but does not fail the run

Row-level problems are found during cleansing (raw -> staging) and kept in
staging.stg_healthcare_records.dq_issues; the report below summarises them.
"""

import logging

from sqlalchemy import text

from config.database import engine


log = logging.getLogger("checks")

# Rows that reach the warehouse
LOADABLE = "staging.stg_healthcare_records WHERE dq_status <> 'rejected'"

CHECKS = [
    # ---- Reconciliation: do the layers agree? ----
    ("raw_vs_staging_row_gap", "error", """
        SELECT ABS(
            (SELECT COUNT(*) FROM raw.healthcare_records)
          - (SELECT COUNT(*) FROM staging.stg_healthcare_records))
    """),
    ("encounters_not_in_warehouse", "error", f"""
        SELECT ABS(
            (SELECT COUNT(DISTINCT encounter_id) FROM {LOADABLE})
          - (SELECT COUNT(*) FROM warehouse.fact_encounters))
    """),
    ("claims_not_in_warehouse", "error", f"""
        SELECT ABS(
            (SELECT COUNT(DISTINCT claim_id) FROM {LOADABLE})
          - (SELECT COUNT(*) FROM warehouse.fact_claims))
    """),

    ("encounters_without_experience_row", "error", """
        SELECT COUNT(*) FROM warehouse.fact_encounters e
        WHERE NOT EXISTS (SELECT 1 FROM warehouse.fact_patient_experience x
                          WHERE x.encounter_id = e.encounter_id)
    """),
    ("warehouse_steps_behind_staging", "error", """
        SELECT COUNT(*) FROM staging.etl_watermark
        WHERE last_row < (SELECT MAX(staging_id)
                          FROM staging.stg_healthcare_records)
    """),

    # ---- Cleansing results ----
    ("malformed_csv_rows", "warn", """
        SELECT COUNT(*) FROM staging.stg_healthcare_records
        WHERE dq_status = 'rejected' AND 'malformed_row' = ANY (dq_issues)
    """),
    ("staging_rows_rejected", "warn", """
        SELECT COUNT(*) FROM staging.stg_healthcare_records
        WHERE dq_status = 'rejected'
    """),
    ("staging_rows_with_warnings", "warn", """
        SELECT COUNT(*) FROM staging.stg_healthcare_records
        WHERE dq_status = 'warning'
    """),
    ("encounters_with_unknown_patient", "warn", """
        SELECT COUNT(*) FROM warehouse.fact_encounters WHERE patient_key = -1
    """),
    ("duplicate_encounter_ids_in_staging", "warn", f"""
        SELECT COUNT(encounter_id) - COUNT(DISTINCT encounter_id)
        FROM {LOADABLE}
    """),

    # ---- Value checks on the warehouse (cleansing should keep these at 0) ----
    ("invalid_age", "error", """
        SELECT COUNT(*) FROM warehouse.fact_encounters
        WHERE age < 0 OR age > 120
    """),
    ("invalid_spo2", "error", """
        SELECT COUNT(*) FROM warehouse.fact_encounters
        WHERE spo2_pct < 0 OR spo2_pct > 100
    """),
    ("negative_length_of_stay", "error", """
        SELECT COUNT(*) FROM warehouse.fact_encounters WHERE los_days < 0
    """),
    ("discharge_before_admit", "warn", """
        SELECT COUNT(*) FROM warehouse.fact_encounters
        WHERE discharge_timestamp < admit_timestamp
    """),
    ("allowed_amount_above_charge", "warn", """
        SELECT COUNT(*) FROM warehouse.fact_claims
        WHERE allowed_amount_usd > submitted_charge_usd
    """),
]

ROW_COUNT_TABLES = [
    "raw.healthcare_records",
    "staging.stg_healthcare_records",
    "warehouse.fact_encounters",
    "warehouse.fact_claims",
    "warehouse.fact_patient_experience",
    "warehouse.fact_equipment_usage",
    "warehouse.fact_inventory",
    "warehouse.fact_workforce",
]


def print_row_counts():
    log.info("Row counts")
    with engine.connect() as connection:
        for table in ROW_COUNT_TABLES:
            count = connection.execute(
                text(f"SELECT COUNT(*) FROM {table}")
            ).scalar_one()
            log.info(f"  {table:<40} {count:>14,}")


def print_cleansing_report(limit=15):
    """Most frequent cleansing issues (uses the small partial index)."""
    with engine.connect() as connection:
        statuses = dict(connection.execute(text("""
            SELECT dq_status, COUNT(*)
            FROM staging.stg_healthcare_records
            GROUP BY dq_status;
        """)).all())

        issues = connection.execute(text("""
            SELECT issue, COUNT(*) AS n
            FROM staging.stg_healthcare_records s,
                 unnest(s.dq_issues) AS issue
            WHERE s.dq_status <> 'clean'
            GROUP BY issue
            ORDER BY n DESC, issue
            LIMIT :limit;
        """), {"limit": limit}).all()

    log.info("Cleansing (staging)")
    for status in ("clean", "warning", "rejected"):
        log.info(f"  {status:<40} {statuses.get(status, 0):>14,}")

    if issues:
        log.info("  Most frequent issues:")
        for issue, n in issues:
            log.info(f"    {issue:<38} {n:>14,}")


def run_quality_checks():
    """Returns True when no 'error' check failed."""
    print_row_counts()
    print_cleansing_report()

    log.info("Quality checks")
    errors = 0

    for name, severity, sql in CHECKS:
        try:
            with engine.connect() as connection:
                bad_rows = connection.execute(text(sql)).scalar_one() or 0
        except Exception as error:
            log.error(f"  [ERROR] {name}: could not run ({error})")
            errors += 1
            continue

        status = "PASS" if bad_rows == 0 else "FAIL"

        with engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO staging.data_quality_results
                    (check_name, severity, bad_rows, status)
                VALUES (:name, :severity, :bad_rows, :status);
            """), {"name": name, "severity": severity,
                   "bad_rows": bad_rows, "status": status})

        level = (logging.INFO if status == "PASS" else
                 logging.ERROR if severity == "error" else logging.WARNING)
        log.log(level, f"  [{status}] {name:<38} bad rows: {bad_rows:,} ({severity})")

        if status == "FAIL" and severity == "error":
            errors += 1

    if errors == 0:
        log.info("All error-level checks passed")
    else:
        log.error(f"{errors} error-level check(s) failed")

    return errors == 0

