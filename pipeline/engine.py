"""One-pass event aggregation with explicit cohort and time boundaries."""
from collections import Counter
from datetime import date
from functools import lru_cache
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from . import VERSION
from .inputs import DATES, FLAGS, ID, OPTIONAL, REQUIRED, records


@lru_cache(maxsize=2048)
def service_year(value):
    if len(value) != 8 or not value.isascii() or not value.isdigit():
        raise ValueError("expected YYYYMMDD")
    try:
        return date.fromisoformat(value).year
    except ValueError:
        raise ValueError("invalid event date") from None


def cohort(root, receipts):
    members = {}
    groups = {(flag, key): [] for flag in FLAGS for key in ("1", "2")}
    for row in records(root / "beneficiary_2008.zip", (ID, *FLAGS), receipts):
        key = row[0]
        if key in members:
            raise ValueError("duplicate baseline key")
        members[key] = len(members)
        for flag, value in zip(FLAGS, row[1:], strict=True):
            if (flag, value) not in groups:
                raise ValueError(f"unexpected {flag} code")
            groups[flag, value].append(members[key])
    return members, groups


def summarize(root, *, followup=False, strict=False, audit_dates=False):
    root = Path(root)
    missing = [k for k in (*REQUIRED, *OPTIONAL) if not (root / f"{k}.zip").is_file()]
    if (strict and missing) or set(missing).intersection(REQUIRED):
        raise ValueError("missing sources: " + ", ".join(missing))
    receipts = {}
    members, groups = cohort(root, receipts)
    for name in OPTIONAL:
        if name in missing:
            continue
        seen = set()
        for (key,) in records(root / f"{name}.zip", (ID,), receipts):
            if key in seen:
                raise ValueError(f"duplicate key in {name}")
            seen.add(key)

    tables, cube, distributions = {}, [], {}
    for kind, field in DATES.items():
        counts = [0] * len(members)
        excluded = Counter()
        for key, stamp in records(root / f"{kind}.zip", (ID, field), receipts):
            try:
                year = service_year(stamp)
            except ValueError:
                if not audit_dates:
                    raise
                excluded["invalid_date"] += 1
                continue
            if not 2008 <= year <= 2010:
                if not audit_dates:
                    raise ValueError("event outside source period")
                excluded["before_period" if year < 2008 else "after_period"] += 1
                continue
            if followup and year == 2008:
                excluded["baseline_year"] += 1
            elif key not in members:
                excluded["outside_cohort"] += 1
            else:
                counts[members[key]] += 1
        total = sum(counts)
        rows = receipts[kind]["rows"]
        if total + sum(excluded.values()) != rows:
            raise RuntimeError("unbalanced event counts")
        tables[kind] = {"rows": rows, "included": total, "excluded": dict(excluded)}
        ordered = sorted(counts)
        n = len(ordered)
        distributions[kind] = {
            "n": n, "mean": total / n, "any_event_prevalence": 1 - counts.count(0) / n,
            **{name: ordered[round(p * (n - 1))]
               for name, p in (("median", .5), ("p90", .9), ("p99", .99))}
        }
        for (flag, value), indexes in groups.items():
            if not indexes:
                continue
            events = sum(counts[i] for i in indexes)
            active = sum(counts[i] > 0 for i in indexes)
            size = len(indexes)
            cube.append({
                "feature": flag, "group": "condition" if value == "1" else "no_condition",
                "target": kind, "n": size, "events": events,
                "any_event_prevalence": active / size, "mean_event_count": events / size,
            })
    return {
        **({"date_policy": "exclude_and_count"} if audit_dates else {}),
        "schema": "healthsolver.synthetic-claims.v1", "version": VERSION,
        "window": [2009 if followup else 2008, 2010], "missing_optional": missing,
        "inputs": receipts, "unique_beneficiaries_2008": len(members),
        "event_tables": tables, "event_rows": sum(t["rows"] for t in tables.values()),
        "event_count_distribution": distributions, "association_cube": cube,
    }


def publish(report, destination):
    """Replace a complete report in one same-filesystem operation."""
    destination = Path(destination)
    if destination.suffix != ".json":
        raise ValueError("output must end in .json")
    payload = json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + "\n"
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=destination.parent, delete=False) as tmp:
        path = Path(tmp.name)
    try:
        path.write_bytes(payload.encode())
        path.replace(destination)
    finally:
        path.unlink(missing_ok=True)
