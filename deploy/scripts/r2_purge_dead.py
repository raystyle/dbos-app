#!/usr/bin/env python3
"""r2-gate-shell 治理：死前缀清除（白名单外顶层前缀全删）。

白名单（v2 终局活面）：bronze/silver/gold/lake-staging（湖链）、
downloads/cleaned/scan-content（worker 原始产物）、dev（烟测）、
chrome/raw（预留）、**quickwit（搜索索引 split 存储——事故判例
2027-01-02：quickwit 容器的本地卷只是 metastore，index_uri 指向
s3://dbos-app-data/quickwit/*，误删导致索引全灭，须删索引重建+
silver_sync --version 0 全量重灌恢复；crawl-receipts/pages 是
Kafka 时代死源索引，删除正确不重建）**。
死面判例（2027-01-02 盘点）：__r2_data_catalog（Basin catalog 残留
2400 键，最后写 12-30）、downloads-done/scan/exports/*-staging
（烟测与退役流残留）。

用法：
  python3 r2_purge_dead.py --dry-run   # 盘点（默认）
  python3 r2_purge_dead.py --apply     # 执行删除
"""
import os
import sys

import boto3
from botocore.config import Config

KEEP = {
    "bronze", "silver", "gold", "lake-staging",
    "downloads", "cleaned", "scan-content",
    "dev", "chrome", "raw",
    "quickwit",  # 搜索索引 split 存储（事故判例：勿删）
}


def main():
    apply = "--apply" in sys.argv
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

    dead = []
    token = None
    while True:
        kw = {"Bucket": bucket, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        r = s3.list_objects_v2(**kw)
        for o in r.get("Contents", []):
            if o["Key"].split("/")[0] not in KEEP:
                dead.append(o["Key"])
        if not r.get("IsTruncated"):
            break
        token = r.get("NextContinuationToken")

    print("dead keys:", len(dead))
    print("dead prefixes:", sorted({k.split("/")[0] for k in dead}))
    if not apply or not dead:
        print("dry-run（--apply 执行删除）")
        return
    # 分批删（delete_objects 上限 1000/批）
    for i in range(0, len(dead), 1000):
        batch = [{"Key": k} for k in dead[i : i + 1000]]
        resp = s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
        errs = resp.get("Errors", [])
        print(f"batch {i // 1000}: deleted={len(resp.get('Deleted', []))} errors={len(errs)}")
    print("purged")


if __name__ == "__main__":
    main()
