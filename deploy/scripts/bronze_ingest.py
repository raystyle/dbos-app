#!/usr/bin/env python3
"""bronze_ingest —— bronze Delta 表 → Quickwit 索引灌入(通用面)。

模板族(template-bronze.yaml)已开自动建索引:对 bronze-* 索引直接
ingest 即可。payload 展开:顶层缺的检索列(ip/port/service_name)
从 payload JSON 升顶层。raw_json/payload 截 8KB(防巨 doc)。

用法(容器内,凭据 env):
  bronze_ingest.py <table> [--batch N]     # 表名如 quake_service
  索引名 = bronze-<table>(模板 glob 路由)
"""
import json
import os
import subprocess
import sys
import tempfile

import polars as pl

OPTS = {
    "AWS_ACCESS_KEY_ID": os.environ["R2_ACCESS_KEY_ID"],
    "AWS_SECRET_ACCESS_KEY": os.environ["R2_SECRET_ACCESS_KEY"],
    "AWS_ENDPOINT_URL": f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
    "AWS_REGION": "auto",
}
QW = os.environ.get("QUICKWIT_URL", "http://quickwit:7280")
# payload 里升顶层的检索列
LIFT = ("ip", "port", "service_name", "hostname", "country", "query", "doc_id", "url", "status")


def main():
    table = sys.argv[1]
    batch_n = 50
    if "--batch" in sys.argv:
        batch_n = int(sys.argv[sys.argv.index("--batch") + 1])
    index = f"bronze-{table}"
    df = pl.read_delta(f"s3://dbos-app-data/bronze/{table}", storage_options=OPTS)
    print(f"{table}: {df.height} rows -> {index}")
    docs = []
    for r in df.iter_rows(named=True):
        d = {k: ("" if v is None else v) for k, v in r.items()}
        # payload 展开(bronze 原样 → 检索结构化)
        try:
            inner = json.loads(d.get("payload") or "{}")
            if not isinstance(inner, dict):
                inner = {}
        except Exception:
            inner = {}
        for k in LIFT:
            if k in inner and not d.get(k):
                d[k] = inner[k]
        for k in ("port", "status"):
            try:
                d[k] = int(d.get(k) or 0)
            except (TypeError, ValueError):
                d[k] = 0
        for k in ("raw_json", "payload"):
            s = d.get(k) or ""
            if len(s) > 8000:
                d[k] = s[:8000]
        docs.append(d)
    total, fails = 0, 0
    for i in range(0, len(docs), batch_n):
        batch = docs[i:i + batch_n]
        with tempfile.NamedTemporaryFile("w", suffix=".ndjson", delete=False) as f:
            f.write("\n".join(json.dumps(d, default=str) for d in batch))
            tmpf = f.name
        r = subprocess.run(
            ["curl", "-sS", "--max-time", "60", "-X", "POST",
             f"{QW}/api/v1/{index}/ingest",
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
