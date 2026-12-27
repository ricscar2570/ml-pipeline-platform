"""Fetch the fixed CMS synthetic sample into a new local directory."""
import argparse
import json
from pathlib import Path
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
import zipfile

from .inputs import OPTIONAL, REQUIRED

SOURCES = json.loads(Path(__file__).with_name("sources.json").read_text())


def download(url, target):
    for attempt in range(3):
        try:
            with urlopen(url, timeout=90) as response, target.open("wb") as stream:
                while chunk := response.read(1024 * 1024):
                    if stream.tell() + len(chunk) > 1024**3:
                        raise ValueError("archive exceeds 1 GiB")
                    stream.write(chunk)
            if not zipfile.is_zipfile(target):
                raise ValueError(f"{target.name}: invalid ZIP")
            return
        except (URLError, TimeoutError) as error:
            if isinstance(error, HTTPError) and error.code < 500 and error.code != 429:
                raise
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def acquire(destination, strict=False):
    destination = Path(destination)
    if destination.exists():
        raise FileExistsError("use a new snapshot directory")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        stage = Path(tmp) / "snapshot"
        stage.mkdir()
        for key in (*REQUIRED, *OPTIONAL):
            file = stage / f"{key}.zip"
            try:
                download(SOURCES[file.name], file)
            except HTTPError as exc:
                if strict or key in REQUIRED or exc.code != 404:
                    raise
                file.unlink(missing_ok=True)
                print(f"Optional file unavailable: {key} (HTTP 404)")
            else:
                print(file.name, file.stat().st_size)
        stage.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory")
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()
    acquire(args.directory, args.strict)
