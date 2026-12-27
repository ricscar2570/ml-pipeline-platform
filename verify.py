"""Compare a fresh CMS report with the independently recorded Actions receipt."""
from hashlib import sha256
import json
from pathlib import Path
import sys


def verify(raw, reference):
    candidate = json.loads(raw)
    cells = candidate.pop("association_cube")
    if len(cells) != 66 or candidate != reference["summary"]:
        raise ValueError("coverage, counts or source digests changed")
    if sha256(raw).hexdigest() != reference["report_sha256"]:
        raise ValueError("report bytes changed, inspect aggregate cells and formatting")


if __name__ == "__main__":
    receipt = Path(__file__).with_name("evidence") / "cms.json"
    verify(Path(sys.argv[1]).read_bytes(), json.loads(receipt.read_text()))
    print("CMS receipt and complete report digest match")
