"""px CLI 入口：submit / jobs / watch / fetch / analyze / csv / query。

用法:
  px submit <urls.txt> [--rate N] [--tech|--rt|--ip|--tls|--cdn]
  px jobs [N]
  px watch <workflow-id>
  px fetch <prefix> [dir]        # R2 直取 → 本地文件 + 分析速览
  px analyze <prefix>            # Polars 分析（状态/技术栈/响应时间）
  px csv <prefix> <out.csv>
  px query <prefix> <expr>        # Polars 筛选，如 "status == 200"
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import analyze as az
from . import remote


def cmd_submit(a):
    targets = [l.strip() for l in Path(a.file).read_text().splitlines()
               if l.strip() and not l.startswith("#")]
    if not targets:
        sys.exit("输入无目标")
    extras = [k for k in ("tech", "response-time", "ip", "tls", "cdn")
               if getattr(a, k.replace("-", "_"))]
    print(remote.submit(targets, rate=a.rate, extras=extras))
    print(f"==> 已投递 {len(targets)} 目标（px jobs 查进度）")


def cmd_jobs(a):
    for wf, st in remote.jobs(a.limit or 10):
        print(f"{wf:48} {st}")


def cmd_watch(a):
    print(f"等待 {a.id} …", end="", flush=True)
    st = remote.watch(a.id, on_tick=lambda s: print(".", end="", flush=True))
    print()
    if st == "SUCCESS":
        prefix = _wf_prefix(a.id)
        print(f"SUCCESS ✓ → px analyze {prefix}")


def _wf_prefix(wf_id: str) -> str:
    """workflow_id → R2 scan/ 前缀（sanitize 判例：':' 全部 → '_'，含首段）。"""
    return wf_id.replace(":", "_")


def cmd_fetch(a):
    from . import r2

    out_dir = Path(a.dir or "px-data")
    out_dir.mkdir(parents=True, exist_ok=True)
    prefix = a.prefix if a.prefix.startswith("scan_") else _wf_prefix(a.prefix)
    n = 0
    for key in r2.list_keys(f"scan/{prefix}"):
        dest = out_dir / Path(key).name
        r2.download(key, dest)
        print(f"  {dest}")
        n += 1
    if not n:
        sys.exit(f"scan/{prefix}* 无产物")
    for f in sorted(out_dir.glob("*.analysis.json")):
        print(f"\n=== {f.name} ===")
        print(f.read_text())


def cmd_analyze(a):
    prefix = a.prefix if a.prefix.startswith("scan_") else _wf_prefix(a.prefix)
    az.analyze(az.fetch_df(prefix))


def cmd_csv(a):
    df = az.fetch_df(a.prefix if a.prefix.startswith("scan_") else _wf_prefix(a.prefix))
    df.write_csv(a.out)
    print(f"==> {df.height} 行 → {a.out}")


def cmd_query(a):
    import polars as pl

    prefix = a.prefix if a.prefix.startswith("scan_") else _wf_prefix(a.prefix)
    df = az.fetch_df(prefix)
    try:
        expr = eval(a.expr, {"pl": pl})  # noqa: S307（本机受信输入）
    except Exception as e:
        sys.exit(f"表达式错误: {e}")
    print(df.filter(expr))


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

    f = sub.add_parser("fetch", help="R2 直取产物")
    f.add_argument("prefix")
    f.add_argument("dir", nargs="?")
    f.set_defaults(fn=cmd_fetch)

    an = sub.add_parser("analyze", help="Polars 分析")
    an.add_argument("prefix")
    an.set_defaults(fn=cmd_analyze)

    c = sub.add_parser("csv", help="导出 CSV")
    c.add_argument("prefix")
    c.add_argument("out")
    c.set_defaults(fn=cmd_csv)

    q = sub.add_parser("query", help="Polars 筛选")
    q.add_argument("prefix")
    q.add_argument("expr")
    q.set_defaults(fn=cmd_query)

    a = p.parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    main()
