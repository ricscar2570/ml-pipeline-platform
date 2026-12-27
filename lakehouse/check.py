"""Integration test using a real local Spark JVM and Iceberg Hadoop catalog."""
import json
import os
from pathlib import Path
import sys
import tempfile
from unittest.mock import patch

from pyspark.sql import SparkSession
from pipeline.demo import generate
from .job import run
from .stage import stage


def main(work):
    raw = work / "demo"
    generate(raw)
    spark = (SparkSession.builder.master("local[2]").appName("hs-parity")
             .config("spark.ui.enabled", "false")
             .config("spark.jars", os.environ["ICEBERG_JAR"])
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lake.type", "hadoop")
             .config("spark.sql.catalog.lake.warehouse", (work / "warehouse").as_uri())
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark.sql("CREATE NAMESPACE lake.demo")
        for raw_path, followup in [(raw, False), (raw, True)] + [(Path(p), False) for p in sys.argv[1:]]:
            batch = stage(raw_path, work / "landing", followup)
            first = run(spark, str(batch), "demo")
            print(json.dumps(first), flush=True)
            if raw_path == raw and not followup:
                second = run(spark, str(batch), "demo")
                assert first["snapshot_id"] != second["snapshot_id"]
                assert spark.table(first["table"]).count() == 66
                old = spark.read.option("snapshot-id", str(first["snapshot_id"])).table(first["table"])
                assert old.count() == 66
                # A bad independent reference must stop before any Iceberg commit.
                ref = json.loads((batch / "manifest.json").read_bytes())["reference"]
                ref["association_cube"][0]["events"] += 1
                with patch("lakehouse.job.validate", return_value=(batch.name, ref)):
                    try:
                        run(spark, str(batch), "demo")
                    except ValueError as exc:
                        assert "aggregate reconciliation" in str(exc)
                    else:
                        raise AssertionError("mismatch was published")
                snapshots = spark.table(first["table"] + ".snapshots")
                assert {r.snapshot_id for r in snapshots.collect()} == {
                    first["snapshot_id"], second["snapshot_id"]}
                assert all(x.file_format == "PARQUET" for x in spark.table(first["table"] + ".files").collect())
        print("SPARK_ICEBERG_PARITY_OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        main(Path(tmp))
