"""
End-to-end tests on a separate database (created when missing).

    docker compose run --rm -e POSTGRES_DB=healthcare_test etl \
        python -m unittest discover -s tests -t . -v

The database name must end in "_test": its schemas are dropped first.
"""

import csv
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

if not os.getenv("POSTGRES_DB", "").endswith("_test"):
    raise unittest.SkipTest("Set POSTGRES_DB to a name ending in _test")

import psycopg
from psycopg import sql

from config.runtime import PIPELINE_LOCK_ID as LOCK
from ingestion.cleansing_rules import COLUMNS

ROOT = Path(__file__).resolve().parent.parent
DB = os.environ["POSTGRES_DB"]


def connect(dbname):
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.getenv("POSTGRES_PORT", "5432"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=dbname, autocommit=True,
    )


def row(n, **changes):
    data = {c.name: "" for c in COLUMNS}
    data.update(
        patient_id=f"PAT-{n}", birth_year="1964", age="60", sex="female",
        encounter_id=f"enc-{n}", icd10_code="K35.80", claim_id=f"CLM-{n}",
        admit_timestamp="2024-02-19T17:54:00",
        discharge_timestamp="2024-02-21T06:54:00",
        submitted_charge_usd="100", allowed_amount_usd="80",
        payer="Medicare", has_diabetes="1", spo2_pct="95", los_days="2",
    )
    data.update(changes)
    return data


def write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=[c.name for c in COLUMNS])
        writer.writeheader()
        writer.writerows(rows)


def run(*args):
    return subprocess.run(
        [sys.executable, *args], cwd=ROOT, capture_output=True, text=True)


class PipelineTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        with connect("postgres") as admin:
            exists = admin.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s", (DB,)).fetchone()
            if not exists:
                admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(DB)))

        cls.db = connect(DB)
        cls.db.execute("DROP SCHEMA IF EXISTS mart, warehouse, staging, raw CASCADE")

        cls.tmp = tempfile.TemporaryDirectory()
        first = Path(cls.tmp.name) / "first.csv"
        second = Path(cls.tmp.name) / "second.csv"

        write_csv(first, [
            row(1),
            row(2, encounter_id="  "),
            row(3, patient_id=""),
            row(4, age="abc", spo2_pct="150", los_days="-2", sex="F",
                has_diabetes="yes", icd10_code=" k35.80 ",
                admit_timestamp="2024-02-30T10:00:00"),
            row(5, discharge_timestamp="2020-01-01T00:00:00",
                allowed_amount_usd="500"),
            row(6, diagnosis_display='quoted "text"\nwith a line break'),
            row(7),
            row(9, age="3.7", los_days="3.0", payer=" N/A ", state="ny\x00"),
        ])
        with open(first, "a", encoding="utf-8") as f:
            f.write("\nonly,three,fields\n")  # blank line + malformed row
        # Second file: row numbers restart at 1; corrects encounter 1
        write_csv(second, [row(1, age="61", allowed_amount_usd="1"), row(8)])

        cls.results = [
            run("pipeline.py", "--step", "staging"),            # creates the schema
            run("main.py", "--file", str(first), "--rows", "6"),
            run("main.py", "--file", str(first)),               # resumes at row 7
            run("pipeline.py", "--step", "staging"),
            run("pipeline.py", "--step", "facts"),            # must wait for dims
        ]
        cls.facts_before_dims = cls.db.execute(
            "SELECT count(*) FROM warehouse.fact_encounters").fetchone()
        cls.results += [
            run("pipeline.py", "--step", "dimensions"),
            run("pipeline.py", "--step", "facts"),
            run("pipeline.py"),
            run("main.py", "--file", str(second)),
            run("pipeline.py"),
        ]

    @classmethod
    def tearDownClass(cls):
        cls.db.close()
        cls.tmp.cleanup()

    def one(self, query):
        return self.db.execute(query).fetchone()

    def test_all_commands_succeed(self):
        for r in self.results:
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)

    def test_resume_loads_every_row_once(self):
        self.assertEqual(self.one("SELECT count(*) FROM raw.healthcare_records"), (11,))

    def test_statuses(self):
        rows = dict(self.db.execute("""
            SELECT dq_status, count(*) FROM staging.stg_healthcare_records
            GROUP BY 1""").fetchall())
        self.assertEqual(rows, {"clean": 5, "warning": 4, "rejected": 2})

    def test_bad_values_become_null_and_are_recorded(self):
        result = self.one("""
            SELECT age, spo2_pct, los_days, admit_timestamp, sex, has_diabetes,
                   icd10_code, dq_issues
            FROM staging.stg_healthcare_records WHERE encounter_id = 'enc-4'""")
        self.assertEqual(result[:7], (None, None, None, None, "female", True, "K35.80"))
        self.assertEqual(set(result[7]), {
            "invalid:age", "out_of_range:spo2_pct", "out_of_range:los_days",
            "invalid:admit_timestamp"})

    def test_inconsistent_values_are_kept(self):
        self.assertEqual(self.one("""
            SELECT dq_issues, allowed_amount_usd::int
            FROM staging.stg_healthcare_records WHERE encounter_id = 'enc-5'"""),
            (["inconsistent:discharge_before_admit",
              "inconsistent:allowed_above_charge"], 500))

    def test_unknown_patient_is_not_dropped(self):
        self.assertEqual(self.one("""
            SELECT patient_key FROM warehouse.fact_encounters
            WHERE encounter_id = 'enc-3'"""), (-1,))

    def test_second_file_loads_and_corrects(self):
        self.assertEqual(self.one("""
            SELECT e.age, c.allowed_amount_usd::int
            FROM warehouse.fact_encounters e
            JOIN warehouse.fact_claims c USING (encounter_id)
            WHERE e.encounter_id = 'enc-1'"""), (61, 1))
        self.assertEqual(
            self.one("SELECT count(*) FROM warehouse.fact_encounters"), (8,))

    def test_facts_wait_for_dimensions(self):
        self.assertEqual(self.facts_before_dims, (0,))

    def test_malformed_row_is_kept_and_rejected(self):
        self.assertEqual(self.one("""
            SELECT count(*) FROM staging.stg_healthcare_records
            WHERE dq_status = 'rejected' AND 'malformed_row' = ANY (dq_issues)"""), (1,))

    def test_no_silent_rounding_and_null_words(self):
        self.assertEqual(self.one("""
            SELECT age, los_days, payer, state, dq_issues
            FROM staging.stg_healthcare_records WHERE encounter_id = 'enc-9'"""),
            (None, 3, None, 'NY', ['invalid:age']))

    def test_wrong_header_fails(self):
        bad = Path(self.tmp.name) / "bad.csv"
        bad.write_text("a,b\n1,2\n")
        self.assertEqual(run("main.py", "--file", str(bad)).returncode, 1)

    def test_rerun_changes_nothing(self):
        result = run("pipeline.py")
        self.assertEqual(result.returncode, 0)
        self.assertIn("No new data", result.stdout + result.stderr)

    def test_busy_pipeline_is_not_reported_as_success(self):
        self.db.execute("SELECT pg_advisory_lock(%s)", (LOCK,))
        try:
            self.assertEqual(run("pipeline.py").returncode, 3)
            data = Path(self.tmp.name) / "first.csv"
            self.assertEqual(run("main.py", "--file", str(data)).returncode, 3)
        finally:
            self.db.execute("SELECT pg_advisory_unlock(%s)", (LOCK,))

    def test_marts_match_facts(self):
        views = self.db.execute("""
            SELECT table_name FROM information_schema.views
            WHERE table_schema = 'mart'""").fetchall()
        self.assertEqual(len(views), 8)
        for (view,) in views:
            self.db.execute(sql.SQL("SELECT * FROM mart.{}").format(sql.Identifier(view)))
        self.assertEqual(
            self.one("SELECT sum(claims) FROM mart.vw_claims_by_payer"),
            self.one("SELECT count(payer_key) FROM warehouse.fact_claims"))


if __name__ == "__main__":
    unittest.main()
