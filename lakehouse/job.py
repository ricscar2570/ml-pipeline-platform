"""Single-file Spark job shared by local Iceberg and AWS Glue 5.0."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlparse

FEEDS = ("inpatient", "outpatient", "pde")
KEY = "DESYNPUF_ID"
FLAGS = ["SP_" + k for k in
         "ALZHDMTA CHF CHRNKIDN CNCR COPD DEPRESSN DIABETES ISCHMCHT OSTEOPRS RA_OA STRKETIA".split()]


def read_object(uri):
    if uri.startswith("s3://"):
        import boto3
        parsed = urlparse(uri)
        return boto3.client("s3").get_object(Bucket=parsed.netloc, Key=parsed.path[1:])["Body"]
    return Path(uri).open("rb")


def validate(uri):
    with read_object(uri + "/manifest.json") as f:
        raw = f.read()
    key = hashlib.sha256(raw).hexdigest()
    if uri.rsplit("/", 1)[-1] != key:
        raise ValueError("manifest digest mismatch")
    manifest = json.loads(raw)
    for feed in ("beneficiary_2008", *FEEDS):
        digest = hashlib.sha256()
        with read_object(uri + "/" + feed + ".csv") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != manifest["csv_sha256"][feed]:
            raise ValueError(f"{feed}: digest mismatch")
    ref = manifest["reference"]
    if ref["window"] not in ([2008, 2010], [2009, 2010]):
        raise ValueError("unsupported time window")
    return key, ref


def transform(spark, uri, reference):
    from pyspark.sql import functions as F

    def csv(name):
        return spark.read.options(header=True, mode="FAILFAST", inferSchema=False,
                                  multiLine=False).csv(f"{uri}/{name}.csv")

    base = csv("beneficiary_2008").select(KEY, *FLAGS)
    feeds = []
    for feed in FEEDS:
        field = "SRVC_DT" if feed == "pde" else "CLM_FROM_DT"
        feeds.append(csv(feed).select(KEY, F.col(field).alias("stamp"), F.lit(feed).alias("target")))
    events = feeds[0].unionByName(feeds[1]).unionByName(feeds[2])
    year = F.year(F.try_to_timestamp("stamp", F.lit("yyyyMMdd")))
    events = events.join(base.select(KEY).withColumn("member", F.lit(True)), KEY, "left")
    reason = (F.when(~F.col("stamp").rlike("^[0-9]{8}$") | year.isNull() | (year < 1), "invalid_date")
              .when(year < 2008, "before_period").when(year > 2010, "after_period")
              .when(year < reference["window"][0], "baseline_year")
              .when(F.col("member").isNull(), "outside_cohort").otherwise("included"))
    counts = events.withColumn("reason", reason).groupBy(KEY, "target", "reason").count().cache()
    try:
        audit = defaultdict(dict)
        for row in counts.groupBy("target", "reason").sum("count").collect():
            audit[row.target][row.reason] = row[2]
        for feed in FEEDS:
            totals = audit[feed]
            actual = {"rows": sum(totals.values()), "included": totals.pop("included", 0),
                      "excluded": totals}
            if actual != reference["event_tables"][feed]:
                raise ValueError(f"{feed}: event reconciliation failed")
        by_member = (counts.where("reason = 'included'").groupBy(KEY)
                     .pivot("target", list(FEEDS)).sum("count"))
        joined = base.join(by_member, KEY, "left").fillna(0, subset=list(FEEDS))
        pairs = ", ".join(f"'{flag}', {flag}" for flag in FLAGS)
        long = joined.selectExpr(*FEEDS, f"stack(11, {pairs}) as (feature, code)")
        measures = []
        for feed in FEEDS:
            measures.extend([F.sum(feed).alias(feed),
                             F.sum((F.col(feed) > 0).cast("long")).alias(feed + "_active")])
        cells = []
        for row in long.groupBy("feature", "code").agg(F.count("*").alias("n"), *measures).collect():
            group = {"1": "condition", "2": "no_condition"}[row.code]
            for feed in FEEDS:
                cells.append(dict(feature=row.feature, group=group, target=feed, n=row.n,
                                  events=row[feed], mean_event_count=row[feed] / row.n,
                                  any_event_prevalence=row[feed + "_active"] / row.n))
        order = lambda r: (r["feature"], r["group"], r["target"])
        if sorted(cells, key=order) != sorted(reference["association_cube"], key=order):
            raise ValueError("aggregate reconciliation failed")
        return cells
    finally:
        counts.unpersist()


def run(spark, uri, database, catalog="lake"):
    from pyspark.sql import functions as F
    if not re.fullmatch("[a-z][a-z0-9_]{0,62}", database) or catalog not in ("lake", "glue_catalog"):
        raise ValueError("invalid catalog or database")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    key, ref = validate(uri)
    cells = transform(spark, uri, ref)
    table = f"{catalog}.{database}.claims_{ref['window'][0]}"
    rows = spark.createDataFrame([dict(c, batch_id=key) for c in cells])
    if spark.catalog.tableExists(table):
        rows.writeTo(table).overwrite(F.lit(True))
    else:
        (rows.writeTo(table).using("iceberg").tableProperty("format-version", "2")
         .tableProperty("write.format.default", "parquet").create())
    snapshot = spark.sql(f"SELECT snapshot_id FROM {table}.history ORDER BY made_current_at DESC LIMIT 1").first()[0]
    saved = spark.read.option("snapshot-id", str(snapshot)).table(table)
    if {tuple(sorted(r.asDict().items())) for r in saved.collect()} != {
            tuple(sorted(dict(c, batch_id=key).items())) for c in cells} or saved.count() != len(cells):
        raise RuntimeError("snapshot verification failed")
    return {"batch_id": key, "table": table, "snapshot_id": snapshot, "cells": len(cells),
            "event_rows": ref["event_rows"], "audit": ref["event_tables"],
            "missing_optional": ref["missing_optional"]}


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--database", required=True)
    args, _ = parser.parse_known_args()
    if not re.fullmatch("[0-9a-f]{64}", args.batch):
        raise ValueError("invalid batch")
    session = SparkSession.builder.getOrCreate()
    result = run(session, f"s3://{args.bucket}/landing/{args.batch}", args.database, "glue_catalog")
    print(json.dumps(result, sort_keys=True))
