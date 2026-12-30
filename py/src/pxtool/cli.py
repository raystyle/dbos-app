"""px CLI 入口：submit / jobs / watch / stream / analyze / csv。

用法:
  px submit <urls.txt> [--rate N] [--tech|--rt|--ip|--tls|--cdn]
  px jobs [N]
  px watch <workflow-id>
  px stream [--offset N] [--job ID]   # 热层：scan-results 流订阅（--job 按任务重读）
  px analyze [--offset N] [--job ID]  # Polars 分析（状态/技术栈/分位）
  px csv <out.csv> [--offset N] [--job ID]

--job 接受 job_id（`<workflow-id>-job<N>`）或 workflow_id——每条流记录
都带这两列，热层 offset 0 重消费 + 过滤即可按任务重读；冷层经 Nisshi
已自动湖写 Basin Iceberg（永久快照读）。
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import polars as pl

from . import remote, stream


def _load(a, empty_hint: str = "流内暂无记录（px jobs 确认任务完成）"):
    records = stream.consume(fetch_offset=a.offset or 0)
    if not records:
        sys.exit(empty_hint)
    df = stream.to_polars(records)
    if getattr(a, "job", None):
        # job_id 精确或 workflow_id 精确都认（job_id 形如 <wf-id>-job<N>）
        df = df.filter(
            (pl.col("job_id") == a.job) | (pl.col("workflow_id") == a.job)
        )
        if df.is_empty():
            sys.exit(f"任务 {a.job} 在流内无记录")
    return df


def cmd_submit(a):
    targets = [l.strip() for l in Path(a.file).read_text().splitlines()
               if l.strip() and not l.startswith("#")]
    if not targets:
        sys.exit("输入无目标")
    # 旗标名（tech/rt/ip/tls/cdn）→ extras 值（remote 侧 httpx 探测项）
    flag_to_extra = {"tech": "tech", "rt": "response-time", "ip": "ip",
                     "tls": "tls", "cdn": "cdn"}
    extras = [v for f, v in flag_to_extra.items() if getattr(a, f)]
    print(remote.submit(targets, rate=a.rate, extras=extras))
    print(f"==> 已投递 {len(targets)} 目标（px jobs 查进度 / px watch 等终态）")


def cmd_jobs(a):
    for wf, st in remote.jobs(a.limit or 10):
        print(f"{wf:48} {st}")


def cmd_watch(a):
    print(f"等待 {a.id} …", end="", flush=True)
    st = remote.watch(a.id, on_tick=lambda s: print(".", end="", flush=True))
    print()
    if st == "SUCCESS":
        print("SUCCESS ✓ → px stream 看结果 / px analyze 分析")


def cmd_stream(a):
    print(_load(a))


def cmd_analyze(a):
    df = _load(a)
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
    if (df["rt_ms"] > 0).any():
        print("\n[响应时间 ms]")
        print(df.filter(pl.col("rt_ms") > 0).select(
            pl.col("rt_ms").min().alias("min"),
            pl.col("rt_ms").median().alias("p50"),
            pl.col("rt_ms").quantile(0.9).alias("p90"),
            pl.col("rt_ms").max().alias("max"),
        ))


def cmd_csv(a):
    df = _load(a)
    df.write_csv(a.out)
    print(f"==> {df.height} 行 → {a.out}")


def main(argv=None):
    p = argparse.ArgumentParser(prog="px", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("submit", help="投递扫描任务")
    s.add_argument("file")
    s.add_argument("--rate", type=int, default=5)
    for f, h in [("tech", "技术栈"), ("rt", "响应时间"), ("ip", "IP/CNAME"),
                 ("tls", "TLS"), ("cdn", "CDN")]:
        s.add_argument(f"--{f}", action="store_true", help=h)
    s.set_defaults(fn=cmd_submit)

    j = sub.add_parser("jobs", help="列最近工作流")
    j.add_argument("limit", nargs="?", type=int, default=10)
    j.set_defaults(fn=cmd_jobs)

    w = sub.add_parser("watch", help="等终态")
    w.add_argument("id")
    w.set_defaults(fn=cmd_watch)

    st = sub.add_parser("stream", help="scan-results 流订阅（--job 按任务重读）")
    st.add_argument("--offset", type=int, default=0)
    st.add_argument("--job", help="job_id 或 workflow_id 过滤")
    st.set_defaults(fn=cmd_stream)

    an = sub.add_parser("analyze", help="Polars 分析流内记录")
    an.add_argument("--offset", type=int, default=0)
    an.add_argument("--job", help="job_id 或 workflow_id 过滤")
    an.set_defaults(fn=cmd_analyze)

    c = sub.add_parser("csv", help="导出 CSV")
    c.add_argument("out")
    c.add_argument("--offset", type=int, default=0)
    c.add_argument("--job", help="job_id 或 workflow_id 过滤")
    c.set_defaults(fn=cmd_csv)

    a = p.parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    main()
