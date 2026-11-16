"""
Reconciliation and data quality checks.

Each check is one SQL query that returns ONE number: how many bad rows
(0 = pass). Results are stored in staging.data_quality_results.
severity 'error' = the pipeline reports failure (exit code 1)
severity 'warn'  = reported, but does not fail the run
"""

from sqlalchemy import text

from config.database import engine


CHECKS = [
    # ---- Reconciliation: do the layers agree? ----
    ("raw_vs_staging_row_gap", "error", """
        SELECT ABS(
            (SELECT COUNT(*) FROM raw.healthcare_records)
          - (SELECT COUNT(*) FROM staging.stg_healthcare_records))
    """),
    ("encounters_not_in_warehouse", "error", """
        SELECT GREATEST(
            (SELECT COUNT(DISTINCT NULLIF(TRIM(encounter_id), ''))
               FROM staging.stg_healthcare_records)
          - (SELECT COUNT(*) FROM warehouse.fact_encounters), 0)
    """),
    ("claims_not_in_warehouse", "error", """
        SELECT GREATEST(
            (SELECT COUNT(DISTINCT NULLIF(TRIM(claim_id), ''))
               FROM staging.stg_healthcare_records)
          - (SELECT COUNT(*) FROM warehouse.fact_claims), 0)
    """),

    # ---- Source problems that explain dropped rows ----
    ("staging_rows_missing_patient_id", "warn", """
        SELECT COUNT(*) FROM staging.stg_healthcare_records
        WHERE NULLIF(TRIM(patient_id), '') IS NULL
          AND NULLIF(TRIM(encounter_id), '') IS NOT NULL
    """),
    ("duplicate_encounter_ids_in_staging", "warn", """
        SELECT COUNT(NULLIF(TRIM(encounter_id), ''))
             - COUNT(DISTINCT NULLIF(TRIM(encounter_id), ''))
        FROM staging.stg_healthcare_records
    """),

    # ---- Value checks on the warehouse ----
    ("invalid_age", "warn", """
        SELECT COUNT(*) FROM warehouse.fact_encounters
        WHERE age < 0 OR age > 120
    """),
    ("invalid_spo2", "warn", """
        SELECT COUNT(*) FROM warehouse.fact_encounters
        WHERE spo2_pct < 0 OR spo2_pct > 100
    """),
    ("negative_length_of_stay", "warn", """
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


def ensure_results_table():
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS staging.data_quality_results (
                check_id    BIGSERIAL PRIMARY KEY,
                checked_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                check_name  TEXT   NOT NULL,
                severity    TEXT   NOT NULL,
                bad_rows    BIGINT NOT NULL,
                status      TEXT   NOT NULL
            );
        """))


def print_row_counts():
    print("\nRow counts")
    with engine.connect() as connection:
        for table in ROW_COUNT_TABLES:
            count = connection.execute(
                text(f"SELECT COUNT(*) FROM {table}")
            ).scalar_one()
            print(f"  {table:<40} {count:>14,}")


def run_quality_checks():
    """Returns True when no 'error' check failed."""
    ensure_results_table()
    print_row_counts()

    print("\nQuality checks")
    errors = 0

    for name, severity, sql in CHECKS:
        try:
            with engine.connect() as connection:
                bad_rows = connection.execute(text(sql)).scalar_one() or 0
        except Exception as error:
            print(f"  [ERROR] {name}: could not run ({error})")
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

        print(f"  [{status}] {name:<38} bad rows: {bad_rows:,} ({severity})")

        if status == "FAIL" and severity == "error":
            errors += 1

    print("\nQuality checks:", "all error-level checks passed"
          if errors == 0 else f"{errors} error-level check(s) failed")

    return errors == 0


if __name__ == "__main__":
    raise SystemExit(0 if run_quality_checks() else 1)