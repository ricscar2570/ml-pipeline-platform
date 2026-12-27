"""Stream a validated synthetic snapshot into a new, content-addressed batch."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import tempfile

from pipeline.engine import summarize
from pipeline.inputs import DATES, FLAGS, ID, records


def stage(source, root, followup=False):
    source, root = Path(source), Path(root)
    reference = summarize(source, followup=followup, audit_dates=True)
    root.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=root) as work:
        batch = Path(work) / "batch"
        batch.mkdir()
        receipts = {}
        digests = {}
        for name, columns in {"beneficiary_2008": FLAGS, **{k: (v,) for k, v in DATES.items()}}.items():
            fields = (ID, *columns)
            dest = batch / (name + ".csv")
            with dest.open("w", newline="", encoding="utf-8") as f:
                out = csv.writer(f)
                out.writerow(fields)
                out.writerows(records(source / (name + ".zip"), fields, receipts))
            if receipts[name] != reference["inputs"][name]:
                raise ValueError("source changed during staging")
            with dest.open("rb") as f:
                digests[name] = hashlib.file_digest(f, "sha256").hexdigest()
        manifest = json.dumps({"csv_sha256": digests, "reference": reference},
                              sort_keys=True, separators=(",", ":")).encode()
        key = hashlib.sha256(manifest).hexdigest()
        (batch / "manifest.json").write_bytes(manifest)
        target = root / key
        if target.exists():
            for item in batch.iterdir():
                with (target / item.name).open("rb") as old, item.open("rb") as new:
                    if hashlib.file_digest(old, "sha256").digest() != hashlib.file_digest(new, "sha256").digest():
                        raise ValueError("existing batch changed")
        else:
            batch.rename(target)
        return target


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source")
    cli.add_argument("root")
    cli.add_argument("--followup", action="store_true")
    args = cli.parse_args()
    print(stage(args.source, args.root, args.followup))
