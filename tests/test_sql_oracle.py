"""Cross-check aggregates with a separate relational implementation."""
import csv
import io
from pathlib import Path
import random
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile

from pipeline.demo import generate, write_zip
from pipeline.engine import summarize
from pipeline.inputs import ID

# Aggregate before joining so multiple claims never inflate the cohort.
QUERY = """
WITH totals AS (
    SELECT member, count(*) AS events
    FROM claims WHERE stamp BETWEEN ? AND '20101231'
    GROUP BY member
)
SELECT b.flag, count(*), coalesce(sum(t.events),0),
       avg(coalesce(t.events,0)), avg(t.events IS NOT NULL)
FROM baseline b LEFT JOIN totals t USING (member)
GROUP BY b.flag
"""


class SqlOracle(unittest.TestCase):
    def test_sparse_cohorts(self):
        for seed in range(10):
            with self.subTest(seed=seed), TemporaryDirectory() as work:
                root = Path(work)
                generate(root, n=33)
                rng = random.Random(seed)
                db = sqlite3.connect(":memory:")
                self.addCleanup(db.close)
                db.execute("CREATE TABLE baseline(member TEXT PRIMARY KEY, flag TEXT)")
                db.execute("CREATE TABLE claims(member TEXT, stamp TEXT)")
                with ZipFile(root / "beneficiary_2008.zip") as z:
                    rows = csv.DictReader(io.StringIO(z.read(z.namelist()[0]).decode()))
                    db.executemany("INSERT INTO baseline VALUES (?,?)",
                                   [(r[ID], r["SP_DIABETES"]) for r in rows])
                events = [(f"S{rng.randrange(40):06}", f"{rng.randrange(2008,2011)}0101")
                          for _ in range(7 + seed * 9)]
                db.executemany("INSERT INTO claims VALUES (?,?)", events)
                (root / "pde.zip").unlink()
                write_zip(root, "pde", [ID + ",SRVC_DT", *[",".join(r) for r in events]])
                for followup in (False, True):
                    start = "20090101" if followup else "20080101"
                    expected = list(db.execute(QUERY, (start,)))
                    cells = summarize(root, followup=followup)["association_cube"]
                    actual = [("1" if c["group"] == "condition" else "2", c["n"],
                               c["events"], c["mean_event_count"], c["any_event_prevalence"])
                              for c in cells if c["target"] == "pde" and c["feature"] == "SP_DIABETES"]
                    self.assertCountEqual(expected, actual)
