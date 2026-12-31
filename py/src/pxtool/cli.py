"""px CLI 入口：submit / jobs / watch / status / pause / resume / rerun /
stream / analyze / csv。

用法:
  px submit <urls.txt> [--rate N] [--tech|--rt|--ip|--tls|--cdn]
  px jobs [N]                       # 列最近扫描工作流
  px status <id>                    # 查询指定任务状态（+回执摘要）
  px watch <id>                     # 等终态
  px pause <id>                     # 暂停（步进边界停，可 resume 续）
  px resume <id>                    # 恢复（重新入队续跑）
  px rerun <id>                     # 重复任务（fork 全量重放，新 id）
  px stream [--offset N] [--job ID] [--follow]   # 订阅结果（热层流）
  px analyze [--offset N] [--job ID]             # Polars 分析
  px csv <out.csv> [--offset N] [--job ID]       # 导出

--job 接受 job_id（`<workflow-id>-job<N>`）或 workflow_id——每条流记录
都带这两列。控制面全走 control API（http://pi-server:8800，非 ssh）；
冷层经 Nisshi 已自动湖写 Basin Iceberg（永久快照读）。
"""
from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path

import polars as pl

from . import remote, stream, table


def _wf_of(job: str) -> str:
    """job_id（<wf>-jobN）或 workflow_id → workflow_id。"""
    m = re.match(r"^(.*)-job\d+$", job)
    return m.group(1) if m else job


def _load(a, empty_hint: str = "流内暂无记录（px jobs 确认任务完成）") -> pl.DataFrame:
    v = remote.results(job=a.job, offset=a.offset or 0)
    records = v.get("rows", [])
    if not records:
        sys.exit(empty_hint)
    return stream.to_polars(records)


# ---------------- 任务动词 ----------------

def cmd_submit(a):
    targets = [l.strip() for l in Path(a.file).read_text().splitlines()
               if l.strip() and not l.startswith("#")]
    if not targets:
        sys.exit("输入无目标")
    # 旗标名（tech/rt/ip/tls/cdn/follow）→ extras 值（control 侧 httpx 探测项）
    flag_to_extra = {"tech": "tech", "rt": "response-time", "ip": "ip",
                     "tls": "tls", "cdn": "cdn", "follow": "follow"}
    extras = [v for f, v in flag_to_extra.items() if getattr(a, f)]
    r = remote.submit(targets, rate=a.rate, extras=extras, timeout_secs=a.timeout,
                      chunk_size=a.chunk, content=a.content, paths=a.path)
    hint = r.get("workflow_id_hint") or r.get("offset")
    print(f"==> 已投递 {r.get('targets', len(targets))} 目标（预期工作流 {hint}）")
    print("==> px jobs 查实际 id / px watch 等终态")


def cmd_jobs(a):
    for wf, st in remote.jobs(a.limit or 10):
        print(f"{wf:48} {st}")


def cmd_status(a):
    r = remote._api("GET", f"/api/v1/workflows/{a.id}")
    st = r.get("status", "?")
    print(f"{a.id}: {st}")
    if st == "ERROR":
        print(f"错误: {r.get('error') or remote.error_of(a.id)}")
        return
    if st != "SUCCESS":
        return
    rc = remote.receipt(a.id)
    if not rc:
        print("（回执未到——数据流步尚未执行？px watch 等终态）")
        return
    s = rc.get("summary", {})
    print(f"目标 {rc.get('total')} / 存活 {rc.get('alive')} / 耗时 {rc.get('duration_secs')}s"
          f" / 数据面 {rc.get('data_topic', '—')}")
    print(f"状态码: {s.get('status_codes')}")
    if s.get("response_ms"):
        p50, p90, p99 = s["response_ms"]
        print(f"响应 ms: p50={p50:.0f} p90={p90:.0f} p99={p99:.0f}")
    print(f"==> px stream --job {a.id} 看结果 / px analyze --job {a.id} 分析")


def cmd_pause(a):
    remote.pause(a.id)
    print(f"==> 已请求暂停 {a.id}（步进边界停；px resume {a.id} 续跑）")


def cmd_resume(a):
    remote.resume(a.id)
    print(f"==> 已恢复 {a.id}（px status 查进度）")


def cmd_rerun(a):
    r = remote.rerun(a.id)
    print(f"==> 重复任务已派生：{r.get('rerun')}（源 {a.id}，全量重放）")
    print("==> px watch 该新 id 等终态")


def cmd_watch(a):
    print(f"等待 {a.id} …", end="", flush=True)
    st = remote.watch(a.id, on_tick=lambda s: print(".", end="", flush=True))
    print()
    if st == "SUCCESS":
        print("SUCCESS ✓ → px stream --job 看结果 / px analyze --job 分析")


# ---------------- 结果订阅 / 分析 ----------------

def cmd_stream(a):
    if getattr(a, "follow", False):
        if not a.job:
            sys.exit("--follow 需与 --job 同用（订阅指定任务）")
        wf = _wf_of(a.job)
        offset = a.offset or 0
        seen = 0
        print(f"订阅 {a.job}（Ctrl-C 停）…", flush=True)
        while True:
            v = remote.results(job=a.job, offset=offset)
            offset = v.get("next_offset", offset)
            rows = v.get("rows", [])
            if rows:
                print(stream.to_polars(rows))
                seen += len(rows)
            st = remote.status(wf)
            if st in ("SUCCESS", "ERROR", "CANCELLED"):
                if st != "SUCCESS":
                    print(f"任务 {st}: {remote.error_of(wf)}")
                elif seen == 0:
                    print("任务完成但流内无该任务记录")
                return
            time.sleep(3)
    df = _load(a)
    print(df)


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


def cmd_share(a):
    r = remote.share(a.file, ttl_secs=a.ttl, private=a.private)
    print(f"==> {r['bytes']} bytes → {r['key']}")
    print(r["url"])


def main(argv=None):
    p = argparse.ArgumentParser(prog="px", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("submit", help="投递扫描任务")
    s.add_argument("file")
    s.add_argument("--rate", type=int, default=5)
    s.add_argument("--timeout", type=int, default=10, help="httpx 超时秒（默认 10）")
    s.add_argument("--chunk", type=int, default=None,
                   help="每块目标数（默认 100；块=检查点/流批次粒度）")
    s.add_argument("--content", action="store_true",
                   help="抓页面内容归档 R2（行携带 content_key/content_len）")
    s.add_argument("--path", action="append", metavar="PATH",
                   help="自定义路径（可多次；源×路径展开成完整 URL）")
    for f, h in [("tech", "技术栈"), ("rt", "响应时间"), ("ip", "IP/CNAME"),
                 ("tls", "TLS"), ("cdn", "CDN"), ("follow", "跟随重定向")]:
        s.add_argument(f"--{f}", action="store_true", help=h)
    s.set_defaults(fn=cmd_submit)

    j = sub.add_parser("jobs", help="列最近工作流")
    j.add_argument("limit", nargs="?", type=int, default=10)
    j.set_defaults(fn=cmd_jobs)

    w = sub.add_parser("watch", help="等终态")
    w.add_argument("id")
    w.set_defaults(fn=cmd_watch)

    st = sub.add_parser("status", help="查询指定任务状态（+回执摘要）")
    st.add_argument("id")
    st.set_defaults(fn=cmd_status)

    pz = sub.add_parser("pause", help="暂停任务（可 resume 续跑）")
    pz.add_argument("id")
    pz.set_defaults(fn=cmd_pause)

    rs = sub.add_parser("resume", help="恢复已暂停/取消的任务")
    rs.add_argument("id")
    rs.set_defaults(fn=cmd_resume)

    rr = sub.add_parser("rerun", help="重复任务（fork 全量重放）")
    rr.add_argument("id")
    rr.set_defaults(fn=cmd_rerun)

    sm = sub.add_parser("stream", help="订阅任务结果（热层流；--job 过滤）")
    sm.add_argument("--offset", type=int, default=0)
    sm.add_argument("--job", help="job_id 或 workflow_id 过滤")
    sm.add_argument("--follow", action="store_true", help="跟随到任务终态（需 --job）")
    sm.set_defaults(fn=cmd_stream)

    an = sub.add_parser("analyze", help="Polars 分析任务结果")
    an.add_argument("--offset", type=int, default=0)
    an.add_argument("--job", help="job_id 或 workflow_id 过滤")
    an.set_defaults(fn=cmd_analyze)

    c = sub.add_parser("csv", help="导出 CSV")
    c.add_argument("out")
    c.add_argument("--offset", type=int, default=0)
    c.add_argument("--job", help="job_id 或 workflow_id 过滤")
    c.set_defaults(fn=cmd_csv)

    import argparse as _ap
    t = sub.add_parser("table", help="Basin 冷层读（Basin SQL 本机直连）")
    tp = t.add_subparsers(dest="table_cmd", required=True)
    tp.add_parser("list", help="列出表")
    ts = tp.add_parser("show", help="读表（末 N 行）")
    ts.add_argument("name")
    ts.add_argument("n", nargs="?", type=int, default=10)

    def _table_dispatch(a):
        # expire（snapshot 过期）走 pyiceberg RemoveSnapshotsUpdate——
        # catalog REST 对 python TLS 指纹拦（本机），须服务器侧执行；
        # Basin SQL 只读无此操作。见 table.py 模块注释。
        if a.table_cmd == "list":
            table.main(["list"])
        else:
            table.main(["show", a.name, str(a.n)])
    t.set_defaults(fn=_table_dispatch)

    sh = sub.add_parser("share", help="文件→R2→共享URL（公共桶直链/私有presign）")
    sh.add_argument("file")
    sh.add_argument("--ttl", type=int, default=604800,
                    help="秒（仅 --private 时生效，默认 7 天）")
    sh.add_argument("--private", action="store_true", help="主桶 presign 限时链接")
    sh.set_defaults(fn=cmd_share)

    a = p.parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    main()
