"""Publish a verified synthetic landing batch, with its manifest last."""
import argparse
import base64
from pathlib import Path

from .job import FEEDS, validate


def upload(s3, bucket, path):
    key, _ = validate(str(path))
    import json
    digests = json.loads((path / "manifest.json").read_bytes())["csv_sha256"]
    files = [(f"{name}.csv", digests[name]) for name in ("beneficiary_2008", *FEEDS)]
    for name, digest in files + [("manifest.json", key)]:
        obj = {"Bucket": bucket, "Key": f"landing/{key}/{name}"}
        expected = base64.b64encode(bytes.fromhex(digest)).decode()
        with (path / name).open("rb") as body:
            try:
                s3.put_object(**obj, Body=body, IfNoneMatch="*", ChecksumSHA256=expected)
            except s3.exceptions.ClientError as error:
                if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                    raise
                old = s3.head_object(**obj, ChecksumMode="ENABLED")
                if old.get("ChecksumSHA256") != expected:
                    raise ValueError("existing object checksum differs") from error
    return key


if __name__ == "__main__":
    import boto3
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bucket")
    parser.add_argument("batch", type=Path)
    args = parser.parse_args()
    print(upload(boto3.client("s3"), args.bucket, args.batch))
