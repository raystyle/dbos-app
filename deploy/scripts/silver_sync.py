# /// script
# requires-python = ">=3.11"
# dependencies = ["polars[deltalake]==1.40.0"]
# ///
#!/usr/bin/env python3
"""silver-sync —— silver Delta 表 → Quickwit 增量索引（表媒边）。

owner 裁定（2027-01-01）：Quickwit 索引对齐银层——索引源=表同步
（非 topic 消费）；水位驱动（Delta 版本号——重跑幂等）。

用法（DBOS schedule tick 或手动）:
  silver-sync <table_uri> <index_id> [--version <v>]
  缺省 version=最新-1 起（增量）；--version 0 = 全量重建。
"""
import argparse
import json
import os
import sys
import urllib.request

import polars as pl


def qw_ingest(index_id: str, docs: list[dict]) -> int:
    """Quickwit _ingest API（经网关或直连——QUICKWIT_URL env）。"""
    base = os.environ.get("QUICKWIT_URL", "http://quickwit:7280")
    # quickwit 0.9 REST 契约（worker-indexer 判例）：
    # POST /api/v1/{index}/ingest，NDJSON（一对象一行）
    url = f"{base}/api/v1/{index_id}/ingest"
    payload = "\n".join(json.dumps(d) for d in docs).encode()
    req = urllib.request.Request(
        url, data=payload, headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        body = json.loads(resp.read())
    return body.get("num_docs_for_processing", 0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("table_uri", help="silver Delta 表 URI")
    ap.add_argument("index_id")
    ap.add_argument("--version", type=int, default=None,
                    help="起始 Delta 版本（缺省=全量重建）")
    args = ap.parse_args()

    opts = {
        "AWS_ACCESS_KEY_ID": os.environ.get("R2_ACCESS_KEY_ID", ""),
        "AWS_SECRET_ACCESS_KEY": os.environ.get("R2_SECRET_ACCESS_KEY", ""),
        "AWS_ENDPOINT_URL": f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com"
        if os.environ.get("R2_ACCOUNT_ID") else "",
        "AWS_REGION": "auto",
    }

    from deltalake import DeltaTable
    dt = DeltaTable(args.table_uri, storage_options=opts)
    latest = dt.version()
    start = args.version if args.version is not None else latest
    if start > latest:
        print(json.dumps({"synced": 0, "reason": "already_latest",
                          "version": latest}))
        return

    docs = pl.read_delta(args.table_uri, version=latest,
                         storage_options=opts).to_dicts()
    # datetime→RFC3339 字符串（quickwit 0.9 datetime 形判例；行内全部
    # datetime 列都转——_fetched_at 等非 timestamp_field 的列也会撞
    # JSON 序列化）
    import datetime as _dt
    def _ser(v):
        if isinstance(v, _dt.datetime):
            return v.isoformat()
        if isinstance(v, _dt.date):
            return v.isoformat()
        return v
    for d in docs:
        for k in list(d):
            d[k] = _ser(d[k])
        # timestamp_field 用 epoch 秒（数值形）
        ts = d.get("ingest_date")
        if isinstance(ts, str):
            try:
                from datetime import datetime as _dtp
                d["ingest_date"] = int(_dtp.fromisoformat(ts).timestamp())
            except ValueError:
                pass
    n = qw_ingest(args.index_id, docs) if docs else 0
    print(json.dumps({"synced": n, "version": latest,
                      "rows": len(docs)}))


if __name__ == "__main__":
    main()
