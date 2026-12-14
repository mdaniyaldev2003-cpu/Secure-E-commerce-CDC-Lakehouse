"""Publish completed local Delta baseline/GOLD folders to private S3 prefixes.

This copies Delta data files and _delta_log JSON files after Spark jobs finish.
It intentionally does not upload raw streaming CDC Bronze or checkpoints.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path


def load_env(root: Path) -> None:
    env_file = root / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


def upload_tree(s3, bucket: str, local_root: Path, prefix: str) -> int:
    uploaded = 0
    for path in sorted(local_root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(local_root).as_posix()
        key = f"{prefix.rstrip('/')}/{rel}"
        s3.upload_file(str(path), bucket, key)
        uploaded += 1
        if uploaded % 100 == 0:
            print(f"Uploaded {uploaded:,} files under s3://{bucket}/{prefix}")
    return uploaded


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    load_env(root)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET_NAME"))
    parser.add_argument("--prefix", default="secure-ecommerce-lakehouse")
    parser.add_argument("--profile", default=os.getenv("AWS_PROFILE"))
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "ap-southeast-2"))
    args = parser.parse_args()
    if not args.bucket or "REPLACE_WITH" in args.bucket:
        parser.error("Set S3_BUCKET_NAME in .env or pass --bucket.")

    bronze_snapshot = root / "storage" / "bronze" / "mysql_snapshot"
    gold_root = root / "storage" / "gold"
    for required in (bronze_snapshot, gold_root):
        if not required.exists() or not any(required.rglob("_delta_log")):
            parser.error(f"Expected completed Delta tables under {required}; run Spark snapshot jobs first.")

    try:
        import boto3
    except ImportError:
        print("Install optional AWS dependency: pip install -r requirements-aws.txt", file=sys.stderr)
        return 1

    session = boto3.Session(profile_name=args.profile or None, region_name=args.region)
    s3 = session.client("s3")
    # Verify credentials and bucket visibility before copying any files.
    s3.head_bucket(Bucket=args.bucket)

    total = 0
    total += upload_tree(s3, args.bucket, bronze_snapshot, f"{args.prefix}/bronze/mysql_snapshot")
    total += upload_tree(s3, args.bucket, gold_root, f"{args.prefix}/gold")
    print(f"Upload complete: {total:,} files to s3://{args.bucket}/{args.prefix}/")
    print("Raw CDC Bronze, Silver event payloads and Spark checkpoints were not uploaded.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
