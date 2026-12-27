"""Reproduce the legacy row volumes on generated, narrow synthetic inputs."""
import hashlib
import json
from pathlib import Path
import platform
from tempfile import TemporaryDirectory
from time import perf_counter

from pipeline.demo import generate
from pipeline.engine import publish, summarize
from pipeline.inputs import DATES

SIZES = (66_773, 790_790, 5_552_421)
PEOPLE = 116_352


def benchmark(root):
    generate(root, SIZES, PEOPLE)
    start = perf_counter()
    report = summarize(root, strict=True)
    target = root / "report.json"
    publish(report, target)
    seconds = perf_counter() - start
    for name, size in zip(DATES, SIZES, strict=True):
        if report["event_tables"][name] != {"included": size, "rows": size, "excluded": {}}:
            raise RuntimeError(f"unbalanced {name}")
    if len(report["association_cube"]) != 66 or report["unique_beneficiaries_2008"] != PEOPLE:
        raise RuntimeError("unexpected cube or cohort")
    for cell in report["association_cube"]:
        peers = [r for r in report["association_cube"]
                 if (r["feature"], r["target"]) == (cell["feature"], cell["target"])]
        if sum(r["events"] for r in peers) != report["event_tables"][cell["target"]]["rows"]:
            raise RuntimeError("cube reconciliation failed")
    return {
        "input": "generated narrow CSV, three event columns", "python": platform.python_version(),
        "event_tables": report["event_tables"], "cohort": PEOPLE, "cells": 66,
        "rows": sum(SIZES), "seconds": round(seconds, 3),
        "rows_per_second": round(sum(SIZES) / seconds),
        "report_sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
        "inputs": report["inputs"],
    }


if __name__ == "__main__":
    with TemporaryDirectory() as work:
        print(json.dumps(benchmark(Path(work)), indent=2, sort_keys=True))
