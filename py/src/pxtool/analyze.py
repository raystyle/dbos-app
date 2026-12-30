"""结果行解析与 Polars 分析面。"""
from __future__ import annotations

import re

import polars as pl

FIELD_RE = re.compile(r"\[([^\]]*)\]")
_TECH_HINTS = ("HTTP", "Cloudflare", "Amazon", "React", "Nginx", "Apache")


def parse_line(line: str, job: str | None = None) -> dict:
    """`https://url [200] [Title] [5.3s] [Tech1,Tech2]` → 结构化行。

    判例：httpx 响应时间双单位（"821ms" / "1.3s"）；状态码=纯数字括号段；
    技术段=含逗号或已知技术词；首个其余非空段=标题。
    """
    url = line.split(" [", 1)[0].strip()
    status = title = rt_ms = None
    techs: list[str] = []
    for f in FIELD_RE.findall(line):
        if f.isdigit():
            status = int(f)
        elif _is_time(f, "ms"):
            rt_ms = float(f[:-2])
        elif _is_time(f, "s"):
            rt_ms = float(f[:-1]) * 1000.0
        elif "," in f or any(h in f for h in _TECH_HINTS):
            techs += [t.strip() for t in f.split(",") if t.strip()]
        elif title is None and f.strip():
            title = f
    row = {"url": url, "status": status, "title": title, "rt_ms": rt_ms,
           "techs": ",".join(techs)}
    if job is not None:
        row["job"] = job
    return row


def _is_time(f: str, suffix: str) -> bool:
    return f.endswith(suffix) and f[: -len(suffix)].replace(".", "", 1).isdigit()


def fetch_df(prefix: str) -> pl.DataFrame:
    """R2 scan/<prefix>* 的全部 .txt → DataFrame（本机直取，零中转）。"""
    from . import r2

    txts = [k for k in r2.list_keys(f"scan/{prefix}") if k.endswith(".txt")]
    if not txts:
        sys_msg = f"scan/{prefix}* 无 .txt 产物"
        raise SystemExit(sys_msg)
    rows = []
    for k in txts:
        job = k.rsplit("/", 1)[-1].removesuffix(".txt")
        rows += [parse_line(l, job) for l in r2.get_text(k).splitlines() if l.strip()]
    return pl.DataFrame(rows)


def analyze(df: pl.DataFrame) -> None:
    """分析打印：状态码分布 / 技术栈 top / 响应时间分位。"""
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
    print("\n[存活样本]")
    print(df.select("url", "status", "title", "rt_ms").head(10))
