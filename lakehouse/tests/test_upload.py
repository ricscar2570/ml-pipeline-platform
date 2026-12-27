from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from lakehouse.stage import stage
from lakehouse.upload import upload
from pipeline.demo import generate


class Collision(Exception):
    response = {"ResponseMetadata": {"HTTPStatusCode": 412}}


class ObjectTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        generate(root / "fixture")
        self.batch = stage(root / "fixture", root)
        self.s3 = Mock()
        self.s3.exceptions = SimpleNamespace(ClientError=Collision)

    def test_manifest_last(self):
        self.assertEqual(upload(self.s3, "demo", self.batch), self.batch.name)
        calls = self.s3.put_object.call_args_list
        self.assertEqual(len(calls), 5)
        self.assertTrue(calls[-1].kwargs["Key"].endswith("/manifest.json"))
        self.assertTrue(all(c.kwargs["IfNoneMatch"] == "*" for c in calls))

    def test_existing_object_changed(self):
        self.s3.put_object.side_effect = Collision()
        self.s3.head_object.return_value = {"ChecksumSHA256": "wrong"}
        with self.assertRaises(ValueError):
            upload(self.s3, "demo", self.batch)
        self.assertEqual(self.s3.put_object.call_count, 1)

    def test_safe_retry(self):
        upload(self.s3, "demo", self.batch)
        old = [{"ChecksumSHA256": c.kwargs["ChecksumSHA256"]}
               for c in self.s3.put_object.call_args_list]
        self.s3.put_object.side_effect = Collision()
        self.s3.head_object.side_effect = old
        self.assertEqual(upload(self.s3, "demo", self.batch), self.batch.name)
