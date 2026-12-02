"""
Streaming CSV reader.

Guarantees
- Row numbers are stable: data rows are counted after CSV parsing, so quoted
  line breaks and blank lines can never shift the resume position.
- Values are kept exactly as received (no "NA" -> NULL guessing; staging
  decides). Only NUL characters are removed: PostgreSQL cannot store them.
- A row with the wrong number of fields is never shifted into the wrong
  columns. It is kept as {"_malformed_fields": [...]} and rejected in staging.
- The header must contain exactly the expected columns (any order).
"""

import csv

from ingestion.cleansing_rules import COLUMNS, MALFORMED_KEY


csv.field_size_limit(10_000_000)


class HeaderError(ValueError):
    """The CSV columns are not the ones the pipeline expects."""


def check_header(header):
    expected = {column.name for column in COLUMNS}
    duplicates = sorted({name for name in header if header.count(name) > 1})
    missing = sorted(expected - set(header))
    unexpected = sorted(set(header) - expected)

    problems = [
        f"{label}: {', '.join(names)}"
        for label, names in (
            ("missing", missing),
            ("unexpected", unexpected),
            ("duplicate", duplicates),
        )
        if names
    ]
    if problems:
        raise HeaderError("CSV header does not match the rules; "
                          + "; ".join(problems))


def read_batches(file_path, checkpoint, batch_size, stop_row=None):
    """
    Yield (start_row, end_row, records) after `checkpoint`, up to `stop_row`.
    Row 1 is the first data row.
    """
    with open(file_path, encoding="utf-8-sig", errors="replace", newline="") as f:
        reader = csv.reader(f)
        header = [name.strip() for name in next(reader, [])]
        check_header(header)
        width = len(header)

        row_number = 0
        records = []

        for fields in reader:
            if not fields:  # blank line
                continue

            row_number += 1
            if row_number <= checkpoint:
                continue
            if stop_row is not None and row_number > stop_row:
                break

            fields = [value.replace("\x00", "") for value in fields]
            records.append(
                dict(zip(header, fields)) if len(fields) == width
                else {MALFORMED_KEY: fields}
            )

            if len(records) == batch_size:
                yield row_number - len(records) + 1, row_number, records
                records = []

        else:
            row_number += 1  # file ended: same arithmetic as after "break"

        if records:
            end_row = row_number - 1
            yield end_row - len(records) + 1, end_row, records
