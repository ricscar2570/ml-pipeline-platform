"""Generate deterministic toy ZIPs with no external data dependencies."""
import argparse
import zipfile
from pathlib import Path

from .inputs import DATES, FLAGS, ID


def write_zip(root, name, lines):
    with zipfile.ZipFile(root / f"{name}.zip", "x") as archive:
        info = zipfile.ZipInfo(name + ".csv")
        info.compress_type = zipfile.ZIP_DEFLATED
        with archive.open(info, "w") as stream:
            for line in lines:
                stream.write((line + "\n").encode())


def people(n):
    yield ",".join((ID, *FLAGS))
    for i in range(n):
        flags = [str(1 + ((i // (j + 1)) + j) % 2) for j in range(len(FLAGS))]
        yield ",".join([f"S{i:06}", *flags])


def events(kind, n, size, offset):
    yield f"{ID},{DATES[kind]},ROW_NUMBER"
    for i in range(size):
        key = (i * 17 + offset) % n
        stamp = 20080101 + ((i + offset) % 3) * 10000 + i % 28
        yield f"S{key:06},{stamp},{i}"


def generate(root, sizes=(17, 29, 43), n=12):
    root = Path(root)
    root.mkdir(exist_ok=True, parents=True)
    for year in range(2008, 2011):
        write_zip(root, f"beneficiary_{year}", people(n))
    for offset, (kind, size) in enumerate(zip(DATES, sizes, strict=True)):
        write_zip(root, kind, events(kind, n, size, offset))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory")
    generate(parser.parse_args().directory)
