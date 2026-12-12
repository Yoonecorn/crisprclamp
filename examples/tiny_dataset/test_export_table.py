"""Regression tests for the documented single-sample JSONL exporter."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent


class JsonlExport(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.counts = self.root / "raw-counts.jsonl"
        self.out = self.root / "table.tsv"
        self.constructs = self.root / "constructs.tsv"
        self.constructs.write_bytes((HERE / "constructs.tsv").read_bytes())
        self.rows = [json.dumps({"row_id": "C0" + str(i), "counts": [count]})
                     for i, count in enumerate([2, 1, 0, 0, 0], 1)]

    def export(self, records):
        self.counts.write_text("".join(row + "\n" for row in records))
        return subprocess.run([sys.executable, "-B", HERE / "export_table.py",
                               "--jsonl", self.counts, "--constructs", self.constructs,
                               "--output", self.out], capture_output=True, text=True)

    def test_count_and_reference_order(self):
        result = self.export(reversed(self.rows))
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = self.out.read_text().splitlines()[1:]
        self.assertEqual(rows, [f"{line}\t{count}" for line, count in
                                zip(self.constructs.read_text().splitlines(), [2, 1, 0, 0, 0])])

    def test_invalid_input_never_replaces_the_table(self):
        self.out.write_text("previous export")
        cases = [[], self.rows[:-1], self.rows + self.rows[:1],
                 self.rows + ['{"row_id":"other","counts":[1]}'],
                 ['{"row_id":"C01"}'] + self.rows[1:],
                 ['{"row_id":"C01","counts":[2],"counts":[3]}'] + self.rows[1:]]
        for counts in ([], [1, 2], [-1], [True], [0.5], [2**64]):
            cases.append([json.dumps({"row_id": "C01", "counts": counts})] + self.rows[1:])
        for records in cases:
            with self.subTest(records=records):
                self.assertNotEqual(self.export(records).returncode, 0)
                self.assertEqual(self.out.read_text(), "previous export")
        with self.constructs.open("a") as stream:
            stream.write("C01\tG01\tH01\n")
        self.assertNotEqual(self.export(self.rows).returncode, 0)
        self.assertEqual(self.out.read_text(), "previous export")
