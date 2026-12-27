import hashlib
import json
from pathlib import Path
import unittest

from verify import verify

ROOT = Path(__file__).parents[1] / "evidence"


class EvidenceTests(unittest.TestCase):
    def test_receipt_balance(self):
        report = json.loads((ROOT / "cms.json").read_text())["summary"]
        tables = report["event_tables"]
        self.assertEqual(sum(t["rows"] for t in tables.values()), 6_409_984)
        self.assertEqual(sum(t["included"] for t in tables.values()), 6_398_127)
        for key, t in tables.items():
            self.assertEqual(t["rows"], report["inputs"][key]["rows"])
            self.assertEqual(t["rows"], t["included"] + sum(t["excluded"].values()))

    def test_generated_replays(self):
        runs = [json.loads((ROOT / name).read_text())
                for name in ("benchmark.json", "benchmark-313.json", "replay.json")]
        self.assertEqual(len({r["report_sha256"] for r in runs}), 1)
        for r in runs:
            self.assertEqual(r["rows"], 6_409_984)
            self.assertEqual(r["cells"], 66)

    def test_modified_cells(self):
        raw = json.dumps({"association_cube": [0] * 66, "count": 6}).encode()
        receipt = {"summary": {"count": 6}, "report_sha256": hashlib.sha256(raw).hexdigest()}
        verify(raw, receipt)
        with self.assertRaisesRegex(ValueError, "bytes"):
            verify(raw.replace(b"0", b"1"), receipt)
        with self.assertRaisesRegex(ValueError, "counts"):
            verify(raw.replace(b": 6}", b": 7}"), receipt)
