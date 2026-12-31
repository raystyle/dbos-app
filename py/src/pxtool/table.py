"""px table —— Basin 冷层读。

正解架构（.research basin-python-tls-fingerprint-block 收根，2026-12-31）：
走 **Basin SQL**（api.sql.cloudflarestorage.com——CF 官方服务端执行道，
Wrangler 同款）。判例：catalog REST（catalog.cloudflarestorage.com）对
python ssl 家族 ClientHello 定向拦（本机全灭、curl/服务器过、UA 交叉
实验排除 BIC）——但 Basin SQL 端点只拦 `Python-urllib` 默认 UA（1010），
换描述性 UA 即通；本机直连全绿，无需代理/服务器中转。

SQL 只读（SHOW/SELECT/DESCRIBE）；snapshot 过期（expire）仍走
pyiceberg（服务器侧执行——本机被 TLS 拦，见 cli 装配处说明）。
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

ACCOUNT = "f2291a7e3896188d96bdf27e40e1027b"
BUCKET = "dbos-app-data"
NAMESPACE = "nisshi"
SQL_URL = f"https://api.sql.cloudflarestorage.com/api/v1/accounts/{ACCOUNT}/basin-sql/query/{BUCKET}"
WAREHOUSE = f"{ACCOUNT}_{BUCKET}"
# 1010 判例：裸 Python-urllib UA 被 BIC 拦——描述性 UA 必带
UA = "px-cli/0.1 (dbos-app cold-layer reader)"


def _token() -> str:
    t = os.environ.get("CF_CATALOG_TOKEN") or os.environ.get("CONTROL_TOKEN")
    if t:
        return t
    p = Path(__file__).resolve().parents[2] / ".env.local"
    if p.exists():
        for line in p.read_text().splitlines():
            if line.startswith(("CONTROL_TOKEN=", "CF_CATALOG_TOKEN=")):
                return line.split("=", 1)[1].strip()
    sys.exit("缺 catalog token（CF_CATALOG_TOKEN/CONTROL_TOKEN 或 .env.local）")


def sql(query: str) -> dict:
    """Basin SQL 查询（服务端执行，返回 {result:{schema,rows,metrics}}）。"""
    req = urllib.request.Request(
        SQL_URL,
        method="POST",
        data=json.dumps({"warehouse": WAREHOUSE, "query": query}).encode(),
        headers={
            "Authorization": f"Bearer {_token()}",
            "Content-Type": "application/json",
            "User-Agent": UA,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")[:300]
        sys.exit(f"Basin SQL {e.code}: {detail}")
    except urllib.error.URLError as e:
        sys.exit(f"Basin SQL 不可达: {e.reason}")


def _flatten(row: dict) -> dict:
    """行键 '<table>.value[field]' → 扁平列名 field；'<table>.<col>' → col。"""
    out: dict = {}
    for k, v in row.items():
        col = k.rsplit(".", 1)[-1]
        if "[" in col and col.endswith("]"):
            col = col[col.index("[") + 1:-1]
        out[col] = v
    return out


def cmd_list() -> None:
    d = sql(f"SHOW TABLES IN {NAMESPACE}")
    tables = [r.get("table_name") for r in d.get("result", {}).get("rows", [])]
    print(f"{NAMESPACE} namespace:")
    for t in tables:
        print(f"  {t}")
    if not tables:
        print("  （空）")


def cmd_show(name: str, n: int) -> None:
    import polars as pl

    # SQL 只读全量拉（Basin 表量级=扫描规模）；LIMIT 由 SQL 下推
    d = sql(f'SELECT * FROM "{NAMESPACE}"."{name}" LIMIT {n}')
    res = d.get("result", {})
    rows = [_flatten(r) for r in res.get("rows", [])]
    metrics = res.get("metrics", {})
    print(f"== {NAMESPACE}.{name}（末 {n} 行）==")
    if metrics:
        print(f"  扫描 {metrics.get('files_scanned', '?')} 文件 / "
              f"{metrics.get('bytes_scanned', 0)} bytes")
    if not rows:
        print("  （空）")
        return
    df = pl.DataFrame(rows)
    # struct 列展平（value.url → url）
    for c in df.columns:
        if getattr(df[c].dtype, "fields", None):
            df = df.unnest(c)
    with pl.Config(tbl_cols=-1, fmt_str_lengths=36):
        print(df)


def main(argv=None) -> None:
    import argparse

    p = argparse.ArgumentParser(prog="px table", description="Basin Iceberg 冷层读（Basin SQL）")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list", help="列出表")
    s = sub.add_parser("show", help="读表（末 N 行）")
    s.add_argument("name")
    s.add_argument("n", nargs="?", type=int, default=10)
    a = p.parse_args(argv)
    if a.cmd == "list":
        cmd_list()
    else:
        cmd_show(a.name, a.n)


if __name__ == "__main__":
    main()
