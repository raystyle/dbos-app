#!/usr/bin/env python3
"""R2 指定前缀的对象清单（r2-gate-shell 治理盘点用）。用法：prefix 探查。"""
import os
import sys

import boto3
from botocore.config import Config


def main():
    prefix = sys.argv[1] if len(sys.argv) > 1 else ""
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else 10
    account = os.environ["R2_ACCOUNT_ID"]
    s3 = boto3.client(
        "s3",
        endpoint_url=f"https://{account}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
        config=Config(signature_version="s3v4"),
    )
    bucket = os.environ.get("R2_BUCKET", "dbos-app-data")
    r = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=limit)
    for o in r.get("Contents", []):
        print(f'{o["Key"][:100]}\t{o["LastModified"]}\t{o["Size"]}')
    print("key_count:", r.get("KeyCount"))


if __name__ == "__main__":
    main()
