# /// script
# requires-python = ">=3.9"
# dependencies = ["boto3", "polars>=1.0"]
# ///
#!/usr/bin/env python3
"""px-polars —— 本机 Polars 分析面：R2 scan 产物 → DataFrame → 统计/筛选/导出。

用法:
  px-polars analyze <prefix>          # 拉取 R2 scan/<prefix>* → 结构化 → 分析打印
  px-polars csv <prefix> <out.csv>    # 导出 CSV
  px-polars query <prefix> <expr>      # Polars lazy 查询（如 "status == 200"）
  px-polars all                       # 全部 scan 产物一次分析

行形: "https://url [200] [Title] [5.3s] [Tech1,Tech2]" → 列: url/status/title/rt_ms/techs
"""
import io
import json
import re
import sys
from pathlib import Path

import polars as pl

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from px_r2 import load_env, client  # noqa: E402  (px-r2 同面凭据)

FIELD_RE = re.compile(r"\[([^\]]*)\]")


def parse_line(line: str) -> dict:
    url = line.split(" [", 1)[0].strip()
    fields = FIELD_RE.findall(line)
    status = None
    title = None
    rt_ms = None
    techs = []
    for f in fields:
        if f.isdigit():
            status = int(f)
        elif f.endswith("ms") and f[:-2].replace(".", "", 1).isdigit():
            rt_ms = float(f[:-2])
        elif f.endswith("s") and f[:-1].replace(".", "", 1).isdigit():
            rt_ms = float(f[:-1]) * 1000
        elif "," in f or any(k in f for k in ("HTTP", "Cloudflare", "Amazon")):
            techs.extend(t.strip() for t in f.split(",") if t.strip())
        elif title is None and f.strip():
            title = f
    return {"url": url, "status": status, "title": title, "rt_ms": rt_ms,
            "techs": ",".join(techs)}


def fetch_scan_df(prefix: str) -> pl.DataFrame:
    s3 = client(load_env())
    bucket = "dbos-app-data"
    rows = []
    paginator = s3.get_paginator("list_objects_v2") if hasattr(s3, "get_paginator") else None
    if paginator:
        pages = paginator.paginate(Bucket=bucket, Prefix=f"scan/{prefix}")
        keys = [o["Key"] for page in pages for o in page.get("Contents", [])]
    else:
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix=f"scan/{prefix}").get("Contents", [])]
    txts = [k for k in keys if k.endswith(".txt")]
    if not txts:
        sys.exit(f"scan/{prefix}* 无 .txt 产物")
    for k in txts:
        body = s3.get_object(Bucket=bucket, Key=k)["Body"].read().decode()
        for line in body.splitlines():
            if line.strip():
                r = parse_line(line)
                r["job"] = k.split("/")[-1].removesuffix(".txt")
                rows.append(r)
    return pl.DataFrame(rows)


def analyze(df: pl.DataFrame):
    print(f"== 共 {df.height} 行 ==")
    print("\n[状态码分布]")
    print(df.group_by("status").len().sort("len", descending=True))
    print("\n[技术栈 top 15]")
    tech = (
        df.with_columns(pl.col("techs").str.split(",").alias("t"))
        .explode("t")
        .with_columns(pl.col("t").str.strip_chars().alias("t"))
        .filter(pl.col("t") != "")
        .group_by("t").len().sort("len", descending=True).head(15)
    )
    print(tech)
    if df["rt_ms"].null_count() < df.height:
        print("\n[响应时间 ms]")
        print(df.select(
            pl.col("rt_ms").min().alias("min"),
            pl.col("rt_ms").median().alias("p50"),
            pl.col("rt_ms").quantile(0.9).alias("p90"),
            pl.col("rt_ms").max().alias("max"),
        ))


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "all":
        df = fetch_scan_df("")
        analyze(df)
    elif cmd == "analyze":
        df = fetch_scan_df(sys.argv[2])
        analyze(df)
    elif cmd == "csv":
        df = fetch_scan_df(sys.argv[2])
        df.write_csv(sys.argv[3])
        print(f"==> {df.height} 行 → {sys.argv[3]}")
    elif cmd == "query":
        # px-polars query <prefix> "status == 200 & rt_ms < 3000"
        df = fetch_scan_df(sys.argv[2])
        expr = sys.argv[3]
        print(df.filter(pl.expr_from_pyexpr(eval(expr, {"pl": pl}))))
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
