"""Unit tests of the CSV reader (no database needed)."""

import tempfile
import unittest
from pathlib import Path

from ingestion.cleansing_rules import COLUMNS, MALFORMED_KEY
from ingestion.csv_reader import HeaderError, read_batches

NAMES = [c.name for c in COLUMNS]


def line(first, count=len(NAMES)):
    return ",".join([first] + ["x"] * (count - 1)) + "\n"


class CsvReaderTest(unittest.TestCase):

    def read(self, body, checkpoint=0, batch_size=2, stop_row=None, header=None):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "t.csv"
            path.write_bytes(
                ((header or ",".join(NAMES)) + "\n" + body).encode("utf-8"))
            return list(read_batches(path, checkpoint, batch_size, stop_row))

    def first_values(self, batches):
        return [r["patient_id"] for _, _, records in batches for r in records]

    def test_batches_and_row_numbers(self):
        batches = self.read("".join(line(str(n)) for n in range(1, 6)))
        self.assertEqual([(s, e) for s, e, _ in batches], [(1, 2), (3, 4), (5, 5)])

    def test_every_resume_point_gives_every_row_once(self):
        body = (line("1") + "\n" + line('"2\n2"') + "\n\n" + line("3") + line("4"))
        everything = ["1", "2\n2", "3", "4"]
        for checkpoint in range(5):
            for stop in range(checkpoint, 6):
                batches = self.read(body, checkpoint, stop_row=stop)
                self.assertEqual(self.first_values(batches), everything[checkpoint:stop])
                if batches:
                    self.assertEqual(batches[-1][1], min(stop, 4))

    def test_wrong_field_count_is_never_shifted(self):
        width = len(NAMES)
        batches = self.read(line("1", width + 1) + line("2") + line("3", width - 1))
        records = [r for _, _, rs in batches for r in rs]
        self.assertIn(MALFORMED_KEY, records[0])
        self.assertEqual(records[1]["patient_id"], "2")
        self.assertIn(MALFORMED_KEY, records[2])

    def test_values_are_kept_exactly_except_nul(self):
        body = ",".join([" NA ", "a\x00b"] + ["x"] * (len(NAMES) - 2)) + "\n"
        record = self.read(body)[0][2][0]
        self.assertEqual(record[NAMES[0]], " NA ")
        self.assertEqual(record[NAMES[1]], "ab")

    def test_column_order_does_not_matter(self):
        header = ",".join(reversed(NAMES))
        record = self.read(line("last"), header=header)[0][2][0]
        self.assertEqual(record[NAMES[-1]], "last")

    def test_wrong_headers_are_refused(self):
        for header in (",".join(NAMES[1:]), ",".join(NAMES + ["new"]),
                       ",".join(NAMES + [NAMES[0]]), "id"):
            with self.assertRaises(HeaderError):
                self.read(line("1"), header=header)


if __name__ == "__main__":
    unittest.main()
