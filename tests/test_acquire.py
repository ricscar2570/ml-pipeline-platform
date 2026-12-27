from io import BytesIO
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from pipeline.acquire import acquire, download
from pipeline.demo import generate


class AcquisitionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.dest = self.root / "inputs"
        generate(self.root / "fixture")
        self.data = (self.root / "fixture" / "pde.zip").read_bytes()

    @patch("pipeline.acquire.urlopen")
    def test_partial_optional(self, fetch):
        fetch.side_effect = [BytesIO(self.data) for _ in range(5)] + [
            HTTPError("url", 404, "absent", {}, None)]
        acquire(self.dest)
        self.assertEqual(len(list(self.dest.iterdir())), 5)
        self.assertFalse((self.dest / "beneficiary_2010.zip").exists())
        with self.assertRaises(FileExistsError):
            acquire(self.dest)

    @patch("pipeline.acquire.urlopen")
    def test_required_404(self, fetch):
        fetch.side_effect = HTTPError("url", 404, "absent", {}, None)
        with self.assertRaises(HTTPError):
            acquire(self.dest)
        self.assertFalse(self.dest.exists())

    @patch("pipeline.acquire.urlopen")
    def test_strict_optional_404(self, fetch):
        fetch.side_effect = [BytesIO(self.data) for _ in range(5)] + [
            HTTPError("url", 404, "absent", {}, None)]
        with self.assertRaises(HTTPError):
            acquire(self.dest, strict=True)
        self.assertFalse(self.dest.exists())

    @patch("pipeline.acquire.urlopen")
    def test_html_instead_of_archive(self, fetch):
        fetch.return_value = BytesIO(b"<html>")
        with self.assertRaises(ValueError):
            acquire(self.dest)
        self.assertFalse(self.dest.exists())

    @patch("pipeline.acquire.time.sleep")
    @patch("pipeline.acquire.urlopen")
    def test_transient_retry(self, fetch, sleep):
        fetch.side_effect = [TimeoutError(), BytesIO(self.data)]
        download("url", self.dest)
        sleep.assert_called_once_with(1)
        self.assertEqual(self.data, self.dest.read_bytes())
