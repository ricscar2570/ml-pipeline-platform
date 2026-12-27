import argparse
import csv
import json
import zipfile

from .engine import publish, summarize


def main():
    parser = argparse.ArgumentParser(description="Aggregate synthetic DE-SynPUF ZIPs")
    parser.add_argument("directory")
    parser.add_argument("output")
    parser.add_argument("--strict", action="store_true", help="require all six sources")
    parser.add_argument("--followup", action="store_true", help="exclude 2008 events")
    parser.add_argument("--audit-dates", action="store_true",
                        help="count and exclude invalid or out-of-period dates")
    args = parser.parse_args()
    try:
        report = summarize(args.directory, strict=args.strict, followup=args.followup,
                           audit_dates=args.audit_dates)
        publish(report, args.output)
    except (ValueError, OSError, csv.Error, zipfile.BadZipFile, RuntimeError) as exc:
        parser.exit(1, f"Pipeline failed: {exc}\n")
    print(json.dumps({k: report[k] for k in ("event_rows", "window", "missing_optional")}))


if __name__ == "__main__":
    main()
