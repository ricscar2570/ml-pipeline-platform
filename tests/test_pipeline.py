import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from pipeline.demo import generate, people, write_zip
from pipeline.engine import publish, service_year, summarize
from pipeline.inputs import ID, REQUIRED


class ClaimsTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        generate(self.root)
        self.dest = self.root / "report.json"

    def replace(self, *rows, name="pde"):
        (self.root / (name + ".zip")).unlink()
        write_zip(self.root, name, rows)

    def test_reference_parity(self):
        legacy = json.loads(Path(__file__).with_name("legacy.json").read_text())
        result = summarize(self.root, strict=True)
        for key in ("unique_beneficiaries_2008", "event_count_distribution"):
            self.assertEqual(result[key], legacy[key])
        self.assertEqual(legacy["rows"], {k: v["rows"] for k, v in result["event_tables"].items()})
        cells = [{k: v for k, v in row.items() if k != "events"} for row in result["association_cube"]]
        self.assertEqual(len(cells), 66)
        self.assertCountEqual(cells, legacy["association_cube"])

    def test_required_sources(self):
        for key in REQUIRED:
            path = self.root / (key + ".zip")
            saved = path.rename(path.with_suffix(".bak"))
            with self.assertRaisesRegex(ValueError, key):
                summarize(self.root)
            saved.rename(path)

    def test_partial_snapshot(self):
        (self.root / "beneficiary_2010.zip").unlink()
        self.assertEqual(summarize(self.root)["missing_optional"], ["beneficiary_2010"])
        with self.assertRaisesRegex(ValueError, "2010"):
            summarize(self.root, strict=True)

    def test_followup_boundaries_and_orphans(self):
        self.replace(ID + ",SRVC_DT", "S000000,20081231", "S000000,20090101",
                     "S000000,20101231", "X,20100101")
        result = summarize(self.root, followup=True)
        self.assertEqual(result["event_tables"]["pde"], {
            "rows": 4, "included": 2, "excluded": {"outside_cohort": 1, "baseline_year": 1}})
        self.assertEqual(result["event_count_distribution"]["pde"]["median"], 0)
        self.assertEqual(result["window"], [2009, 2010])

    def test_event_grain(self):
        self.replace(ID + ",SRVC_DT", "S000000,20080229", "S000000,20080229")
        self.assertEqual(summarize(self.root)["event_tables"]["pde"]["included"], 2)

    def test_bad_date(self):
        for value in ("20090229", "", "2008-02-29", "unknown", "2008W021"):
            with self.assertRaises(ValueError):
                service_year(value)

    def test_wrong_year(self):
        self.replace(ID + ",SRVC_DT", "A,20110101")
        with self.assertRaisesRegex(ValueError, "period"):
            summarize(self.root)

    def test_duplicate_baseline(self):
        h, row = list(people(1))
        self.replace(h, row, row, name="beneficiary_2008")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            summarize(self.root)

    def test_flag_contract(self):
        h, row = list(people(1))
        self.replace(h, row[:-1] + "9", name="beneficiary_2008")
        with self.assertRaisesRegex(ValueError, "code"):
            summarize(self.root)

    def test_csv_errors(self):
        for header, line in [(ID + ",SRVC_DT", ",20090101"), (ID, "A"),
                             (ID + ",SRVC_DT,SRVC_DT", "A,X,Y"), (ID + ",SRVC_DT", "A")]:
            self.replace(header, line)
            with self.assertRaises(ValueError):
                summarize(self.root)

    def test_empty(self):
        self.replace(ID + ",SRVC_DT")
        with self.assertRaisesRegex(ValueError, "empty"):
            summarize(self.root)

    def test_ambiguous_archive(self):
        with zipfile.ZipFile(self.root / "pde.zip", "a") as z:
            z.writestr("other.csv", "test")
        with self.assertRaisesRegex(ValueError, "one CSV"):
            summarize(self.root)

    def test_digest_and_privacy(self):
        result = summarize(self.root)
        for key, receipt in result["inputs"].items():
            digest = hashlib.sha256((self.root / (key + ".zip")).read_bytes()).hexdigest()
            self.assertEqual(digest, receipt["sha256"])
        self.assertNotIn("S000000", json.dumps(result))

    def test_retry_unchanged(self):
        publish(summarize(self.root), self.dest)
        before = self.dest.read_bytes()
        publish(summarize(self.root), self.dest)
        self.assertEqual(before, self.dest.read_bytes())

    def test_replace_failure(self):
        self.dest.write_text("last good")
        with patch.object(Path, "replace", side_effect=OSError("disk")):
            with self.assertRaises(OSError):
                publish({}, self.dest)
        self.assertEqual(self.dest.read_text(), "last good")
        self.assertEqual(len(list(self.root.iterdir())), 7)

    def test_cli_preserves_report(self):
        cmd = [sys.executable, "-m", "pipeline", str(self.root), str(self.dest)]
        subprocess.run(cmd, check=True, capture_output=True)
        before = self.dest.read_bytes()
        (self.root / "pde.zip").write_bytes(b"broken")
        self.assertNotEqual(subprocess.run(cmd, capture_output=True).returncode, 0)
        self.assertEqual(before, self.dest.read_bytes())

    def test_explicit_date_audit(self):
        self.replace(ID + ",SRVC_DT", "Z,20071231", "Z,20110101", "Z,",
                     "S000000,20080229", "S000001,20101231", "X,20090101")
        result = summarize(self.root, followup=True, audit_dates=True)
        self.assertEqual(result["event_tables"]["pde"], {
            "rows": 6, "included": 1, "excluded": {
                "invalid_date": 1, "before_period": 1, "after_period": 1,
                "baseline_year": 1, "outside_cohort": 1}})
        self.assertEqual(result["date_policy"], "exclude_and_count")
