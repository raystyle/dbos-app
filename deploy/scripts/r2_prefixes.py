#!/usr/bin/env python3
"""R2 前缀盘点（r2-gate-shell 收窄面）：顶层前缀对象数分布。"""
import os
import sys

import boto3
from botocore.config import Config

sys.path.insert(0, os.path.dirname(__file__))


def main():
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
    prefixes = {}
    token = None
    while True:
        kw = {"Bucket": bucket, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        for o in resp.get("Contents", []):
            p = o["Key"].split("/")[0]
            prefixes[p] = prefixes.get(p, 0) + 1
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
        if not token:
            break
    for p, n in sorted(prefixes.items(), key=lambda x: -x[1]):
        print(f"{p}\t{n}")


if __name__ == "__main__":
    main()
