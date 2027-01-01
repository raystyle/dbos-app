# /// script
# requires-python = ">=3.11"
# dependencies = ["boto3", "polars>=1.0", "pydantic>=2.7"]
# ///
#!/usr/bin/env python3
"""px-polars —— 本机 Polars 分析面：R2 scan 产物 → DataFrame → 统计/筛选/导出。

用法:
  px-polars analyze <prefix>          # 拉取 R2 scan/<prefix>* → 结构化 → 分析打印
  px-polars csv <prefix> <out.csv>    # 导出 CSV
  px-polars query <prefix> <expr>     # Polars lazy 查询（如 "status == 200"）
  px-polars all                       # 全部 scan 产物一次分析

行形: "https://url [200] [Title] [5.3s] [Tech1,Tech2]" → ScanRow 模型
（pydantic 规范——owner 裁定 2027-01-02：px 家族 Python 面统一
pydantic 模型，行/配置运行时校验替代散 dict）。
"""
import re
import sys
from pathlib import Path
from typing import Optional

import polars as pl
from pydantic import BaseModel, Field, field_validator

sys.path.insert(0, str(Path(__file__).resolve().parent))
from px_r2 import R2Config, client, list_objects  # noqa: E402

FIELD_RE = re.compile(r"\[([^\]]*)\]")


class ScanRow(BaseModel):
    """scan 产物行（解析形——与 worker-http ScanRow 湖链行同构）。"""

    url: str
    status: Optional[int] = None
    title: Optional[str] = None
    rt_ms: Optional[float] = None
    techs: str = ""
    job: str = ""

    @field_validator("status")
    @classmethod
    def status_range(cls, v: Optional[int]) -> Optional[int]:
        if v is not None and not (100 <= v <= 599):
            raise ValueError(f"status 越界: {v}")
        return v

    @field_validator("url")
    @classmethod
    def url_scheme(cls, v: str) -> str:
        if not v.startswith(("http://", "https://")):
            raise ValueError(f"url 无 scheme: {v}")
        return v


class ScanStats(BaseModel):
    """analyze 汇总（机读面——px 主脚本/其他工具消费）。"""

    rows: int
    status_dist: dict[str, int]
    tech_top: list[tuple[str, int]]
    rt_min_ms: Optional[float] = None
    rt_p50_ms: Optional[float] = None
    rt_p90_ms: Optional[float] = None
    rt_max_ms: Optional[float] = None


def parse_line(line: str, job: str) -> ScanRow:
    url = line.split(" [", 1)[0].strip()
    fields = FIELD_RE.findall(line)
    status = None
    title = None
    rt_ms = None
    techs: list[str] = []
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
    return ScanRow(url=url, status=status, title=title, rt_ms=rt_ms,
                   techs=",".join(techs), job=job)


def fetch_scan_rows(prefix: str) -> list[ScanRow]:
    cfg = R2Config.from_env()
    s3 = client(cfg)
    rows: list[ScanRow] = []
    txts = [o.key for o in list_objects(cfg, s3, f"scan/{prefix}") if o.key.endswith(".txt")]
    if not txts:
        sys.exit(f"scan/{prefix}* 无 .txt 产物")
    for k in txts:
        body = s3.get_object(Bucket=cfg.bucket, Key=k)["Body"].read().decode()
        job = k.split("/")[-1].removesuffix(".txt")
        for line in body.splitlines():
            if line.strip():
                rows.append(parse_line(line, job))
    return rows


def rows_to_df(rows: list[ScanRow]) -> pl.DataFrame:
    return pl.DataFrame([r.model_dump() for r in rows])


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


def stats_of(df: pl.DataFrame) -> ScanStats:
    """机读汇总（pydantic 模型——供 px 主脚本 JSON 消费）。"""
    sd = {str(s): n for s, n in
          df.group_by("status").len().sort("len", descending=True).iter_rows()}
    tech = (
        df.with_columns(pl.col("techs").str.split(",").alias("t"))
        .explode("t").with_columns(pl.col("t").str.strip_chars().alias("t"))
        .filter(pl.col("t") != "")
        .group_by("t").len().sort("len", descending=True).head(15)
    )
    rt = None
    if df["rt_ms"].null_count() < df.height:
        rt = df.select(
            pl.col("rt_ms").min(), pl.col("rt_ms").median(),
            pl.col("rt_ms").quantile(0.9), pl.col("rt_ms").max(),
        ).row(0)
    return ScanStats(
        rows=df.height,
        status_dist=sd,
        tech_top=[(str(t), int(n)) for t, n in (tech.iter_rows() if rt is not None else tech.iter_rows())],
        rt_min_ms=rt[0] if rt else None,
        rt_p50_ms=rt[1] if rt else None,
        rt_p90_ms=rt[2] if rt else None,
        rt_max_ms=rt[3] if rt else None,
    )


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "all":
        analyze(rows_to_df(fetch_scan_rows("")))
    elif cmd == "analyze":
        analyze(rows_to_df(fetch_scan_rows(sys.argv[2])))
    elif cmd == "csv":
        df = rows_to_df(fetch_scan_rows(sys.argv[2]))
        df.write_csv(sys.argv[3])
        print(f"==> {df.height} 行 → {sys.argv[3]}")
    elif cmd == "query":
        # px-polars query <prefix> "status == 200 & rt_ms < 3000"
        df = rows_to_df(fetch_scan_rows(sys.argv[2]))
        expr = sys.argv[3]
        print(df.filter(pl.expr_from_pyexpr(eval(expr, {"pl": pl}))))
    elif cmd == "stats":
        # 机读面：JSON 汇总
        import json
        print(json.dumps(stats_of(rows_to_df(fetch_scan_rows(sys.argv[2]))).model_dump(), ensure_ascii=False))
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
