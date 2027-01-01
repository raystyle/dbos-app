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
    # 水位真增量(owner 收账 2027-01-02「全表重灌重复文档堆积」判例):
    # 水位持久化到本地 json(每 tick 读上次同步版本,只拉新版本数据)。
    # --version 0 = 全量重建(重置水位)。
    state_file = os.environ.get(
        "SILVER_SYNC_STATE_DIR", "/tmp/silver-sync")
    os.makedirs(state_file, exist_ok=True)
    state_path = os.path.join(
        state_file, args.table_uri.replace("/", "_") + ".version")
    try:
        last_synced = int(open(state_path).read().strip())
    except Exception:
        last_synced = None

    if args.version is not None:
        # 显式指定:全量到该版本(通常 0=重建)
        start, end = args.version, latest
    elif last_synced is None:
        # 首次:全量
        start, end = 0, latest
    elif last_synced >= latest:
        print(json.dumps({"synced": 0, "reason": "already_latest",
                          "version": latest}))
        return
    else:
        # 真增量:上次同步版本之后的新增文件
        start, end = last_synced + 1, latest

    # 版本区间读:用 get_add_actions 过滤 commit_version,直读新 parquet
    # (判例研究 evo-2027-01-02-multi-index-sync:水位=版本区间)
    if start <= 0 or last_synced is None:
        docs = pl.read_delta(args.table_uri, version=end,
                             storage_options=opts).to_dicts()
    else:
        adds = dt.get_add_actions(flatten=True).to_pylist()
        import polars as _pl
        new_files = [f["path"] for f in adds
                     if int(f.get("commit_version", 0)) >= start]
        if not new_files:
            open(state_path, "w").write(str(latest))
            print(json.dumps({"synced": 0, "reason": "no_new_files",
                              "version": latest}))
            return
        key = {"AWS_ACCESS_KEY_ID": opts["AWS_ACCESS_KEY_ID"],
               "AWS_SECRET_ACCESS_KEY": opts["AWS_SECRET_ACCESS_KEY"],
               "AWS_ENDPOINT_URL": opts["AWS_ENDPOINT_URL"],
               "AWS_REGION": "auto"}
        docs = _pl.read_parquet(
            [f"{args.table_uri.split('//')[0]}//{args.table_uri.split('//')[1].split('/')[0]}/"
             + p for p in new_files], storage_options=key).to_dicts()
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
    n = qw_ingest(args.index_id, docs)
    open(state_path, "w").write(str(end)) if docs else 0
    print(json.dumps({"synced": n, "version": latest,
                      "rows": len(docs)}))


if __name__ == "__main__":
    main()
