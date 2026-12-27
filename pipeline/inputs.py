"""Input contracts for the DE-SynPUF sample 1 subset."""
import csv
import hashlib
import io
import zipfile

ID = "DESYNPUF_ID"
DATES = {"inpatient": "CLM_FROM_DT", "outpatient": "CLM_FROM_DT", "pde": "SRVC_DT"}
FLAGS = tuple("SP_" + name for name in (
    "ALZHDMTA CHF CHRNKIDN CNCR COPD DEPRESSN DIABETES ISCHMCHT OSTEOPRS RA_OA STRKETIA"
).split())
REQUIRED = ("beneficiary_2008", *DATES)
OPTIONAL = ("beneficiary_2009", "beneficiary_2010")


def records(path, required, receipts):
    """Read one CSV without extracting it or persisting identifiers."""
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        stream.seek(0)
        with zipfile.ZipFile(stream) as archive:
            members = [m for m in archive.infolist() if m.filename.lower().endswith(".csv")]
            if len(members) != 1 or members[0].file_size > 8 * 1024**3:
                raise ValueError(f"{path.name}: expected one CSV up to 8 GiB")
            with archive.open(members[0]) as raw, io.TextIOWrapper(
                raw, encoding="utf-8-sig", newline=""
            ) as source:
                reader = csv.reader(source, strict=True)
                header = next(reader, [])
                if not set(required).issubset(header) or len(set(header)) != len(header):
                    raise ValueError(f"{path.name}: missing or duplicate columns")
                indexes = [header.index(field) for field in required]
                count = 0
                for count, row in enumerate(reader, 1):
                    if len(row) != len(header):
                        raise ValueError(f"{path.name}: row width at line {reader.line_num}")
                    values = tuple(row[i].strip() for i in indexes)
                    if not values[0]:
                        raise ValueError(f"{path.name}: blank key at line {reader.line_num}")
                    yield values
                if count == 0:
                    raise ValueError(f"{path.name}: empty CSV")
                receipts[path.stem] = {"sha256": digest, "rows": count}
