
import csv
from pathlib import Path

from sqlalchemy import text
from config.database import engine


# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent

CSV_FILE = PROJECT_ROOT / "data" / "healthcare_raw.csv"

SCHEMA_NAME = "staging"
TABLE_NAME = "stg_healthcare_records"

METADATA_COLUMNS = {
    "source_file",
    "source_row_number",
    "ingested_at",
}


# --------------------------------------------------
# 2. READ ACTUAL CSV HEADERS
# --------------------------------------------------

def get_csv_columns():

    if not CSV_FILE.exists():
        raise FileNotFoundError(
            f"CSV file not found: {CSV_FILE}"
        )

    with open(
        CSV_FILE,
        mode="r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)

        columns = next(reader, None)

    if not columns:
        raise ValueError("The CSV file is empty.")

    # Remove accidental spaces around column names
    columns = [column.strip() for column in columns]

    # Check for empty column names
    if any(not column for column in columns):
        raise ValueError(
            "The CSV contains an empty column name."
        )

    # Check duplicate column names
    if len(columns) != len(set(columns)):
        raise ValueError(
            "The CSV contains duplicate column names."
        )

    # Prevent conflicts with metadata columns
    conflicts = METADATA_COLUMNS.intersection(columns)

    if conflicts:
        raise ValueError(
            f"CSV columns conflict with metadata columns: {conflicts}"
        )

    print(f"Found {len(columns)} CSV columns.")

    return columns


# --------------------------------------------------
# 3. CREATE STAGING TABLE
# --------------------------------------------------

def create_staging_table(columns):

    preparer = engine.dialect.identifier_preparer

    quoted_schema = preparer.quote(SCHEMA_NAME)
    quoted_table = preparer.quote(TABLE_NAME)

    # All source columns initially use TEXT.
    # We will apply correct data types during transformation.
    source_definitions = [
        f"{preparer.quote(column)} TEXT"
        for column in columns
    ]

    metadata_definitions = [
        '"source_file" TEXT NOT NULL',
        '"source_row_number" BIGINT NOT NULL',
        '"ingested_at" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP'
    ]

    all_definitions = (
        source_definitions + metadata_definitions
    )

    all_definitions.append(
        'PRIMARY KEY ("source_file", "source_row_number")'
    )

    create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS
        {quoted_schema}.{quoted_table} (
            {", ".join(all_definitions)}
        );
    """

    with engine.begin() as connection:

        connection.execute(
            text(f"CREATE SCHEMA IF NOT EXISTS {quoted_schema};")
        )

        connection.execute(text(create_table_sql))

        current_database = connection.execute(
            text("SELECT current_database();")
        ).scalar_one()

        actual_columns = connection.execute(
            text("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = :schema_name
                  AND table_name = :table_name
                ORDER BY ordinal_position;
            """),
            {
                "schema_name": SCHEMA_NAME,
                "table_name": TABLE_NAME,
            }
        ).scalars().all()

    expected_columns = (
        columns +
        ["source_file", "source_row_number", "ingested_at"]
    )

    if actual_columns != expected_columns:
        raise RuntimeError(
            "The staging table already exists but its columns "
            "do not match the current CSV headers. "
            "Inspect the existing table before changing it."
        )

    print("\nStaging table created or already exists.")
    print(f"Database: {current_database}")
    print(f"Schema: {SCHEMA_NAME}")
    print(f"Table: {TABLE_NAME}")
    print(f"CSV columns: {len(columns)}")
    print(f"Total table columns: {len(actual_columns)}")


# --------------------------------------------------
# 4. MAIN EXECUTION
# --------------------------------------------------

def main():

    print("Starting staging table creation...")

    columns = get_csv_columns()

    create_staging_table(columns)

    print("\nProcess completed successfully!")


if __name__ == "__main__":
    main()
