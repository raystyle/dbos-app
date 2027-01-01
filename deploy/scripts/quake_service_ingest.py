#!/usr/bin/env python3
"""quake_service 全量灌入 quickwit（bronze → 索引初始化面）。

批量经 curl 子进程（urllib 形 broken pipe 判例）；raw_json 截 8KB。
用法：容器内 `uv run --with polars --with deltalake quake_service_ingest.py [batch]`
"""
import json
import os
import subprocess
import tempfile

import polars as pl

OPTS = {
    "AWS_ACCESS_KEY_ID": os.environ["R2_ACCESS_KEY_ID"],
    "AWS_SECRET_ACCESS_KEY": os.environ["R2_SECRET_ACCESS_KEY"],
    "AWS_ENDPOINT_URL": f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
    "AWS_REGION": "auto",
}
QW = os.environ.get("QUICKWIT_URL", "http://quickwit:7280")


def main():
    batch_n = int(os.sys.argv[1]) if len(os.sys.argv) > 1 else 50
    df = pl.read_delta("s3://dbos-app-data/bronze/quake_service", storage_options=OPTS)
    print("rows:", df.height)
    docs = []
    for r in df.iter_rows(named=True):
        d = {k: ("" if v is None else v) for k, v in r.items()}
        # payload 展开(bronze 原样 → 检索结构化:ip/port/service_name
        # 升顶层列——检索主力字段,免 payload 全文猜 token)
        try:
            inner = json.loads(d.get("payload") or "{}")
        except Exception:
            inner = {}
        for k in ("ip", "port", "service_name", "hostname", "country", "query", "doc_id"):
            if k in inner and not d.get(k):
                d[k] = inner[k]
        # port 归 int(u64 列收字符串会整文档拒——#5561 判例)
        try:
            d["port"] = int(d.get("port") or 0)
        except (TypeError, ValueError):
            d["port"] = 0
        rj = d.get("raw_json") or ""
        if len(rj) > 8000:
            d["raw_json"] = rj[:8000]
        payload_str = d.get("payload") or ""
        if len(payload_str) > 8000:
            d["payload"] = payload_str[:8000]
        docs.append(d)
    total = 0
    fails = 0
    for i in range(0, len(docs), batch_n):
        batch = docs[i:i + batch_n]
        with tempfile.NamedTemporaryFile("w", suffix=".ndjson", delete=False) as f:
            f.write("\n".join(json.dumps(d, default=str) for d in batch))
            tmpf = f.name
        r = subprocess.run(
            ["curl", "-sS", "--max-time", "60", "-X", "POST",
             f"{QW}/api/v1/quake-service/ingest",
             "-H", "content-type: application/json",
             "--data-binary", f"@{tmpf}"],
            capture_output=True, text=True)
        os.unlink(tmpf)
        if r.returncode != 0:
            print(f"BATCH {i} FAIL: {r.stderr[:120]}", flush=True)
            fails += 1
            continue
        try:
            total += json.loads(r.stdout).get("num_docs_for_processing", 0)
        except Exception:
            print(f"BATCH {i} non-JSON: {r.stdout[:100]}", flush=True)
            fails += 1
    print(f"ingested: {total}, failed_batches: {fails}")


if __name__ == "__main__":
    main()
