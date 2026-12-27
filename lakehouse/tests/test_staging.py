from pathlib import Path
import tempfile
import unittest

from pipeline.demo import generate
from lakehouse.stage import stage
from lakehouse.job import validate


class BatchTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.src = self.root / "src"
        generate(self.src)
        self.batch = stage(self.src, self.root)

    def test_hash_replay(self):
        self.assertEqual(self.batch, stage(self.src, self.root))
        self.assertNotEqual(self.batch, stage(self.src, self.root, True))
        self.assertEqual(validate(str(self.batch))[1]["event_rows"], 89)

    def test_corruption(self):
        (self.batch / "pde.csv").write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError, "digest"):
            validate(str(self.batch))
        with self.assertRaisesRegex(ValueError, "changed"):
            stage(self.src, self.root)

    def test_manifest(self):
        (self.batch / "manifest.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "manifest"):
            validate(str(self.batch))

    def test_missing_source(self):
        (self.src / "inpatient.zip").unlink()
        with self.assertRaisesRegex(ValueError, "missing"):
            stage(self.src, self.root)
