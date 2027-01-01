#!/usr/bin/env python3
"""openobserve-analyze —— worker 遥测分析脚本（owner 收账 2027-01-02「专门的分析脚本」）。

OpenObserve org=workers 面（traces span + logs 事件）的 bug/异常分析工具。
OpenObserve 1.3 判例：_search 端点须带 ?stream_type=&stream= 参数（SQL FROM
子句会被端点参数覆盖——FROM "default" 撞 org 名的地雷）。

用法（凭据环境变量，经 sops 或手动注入）:
  openobserve-analyze health                    # 各 worker logs/traces 近 N 分钟流量
  openobserve-analyze errors [--mins N]         # 错误事件 top（level=ERROR）
  openobserve-analyze worker <name> [--mins N]  # 单 worker 事件流（近期 tail）
  openobserve-analyze q3005 [--mins N]          # quake 限流风暴专项
  openobserve-analyze slow [--mins N]           # 慢 span top（duration p95）

环境变量:OPENOBSERVE_URL(缺省 http://pi-server.ts.d3fend.cn:8443/observe)、
OPENOBSERVE_USER/OPENOBSERVE_PASS(OpenObserve basic auth)、OPENOBSERVE_ORG(缺省 workers)
"""
import argparse
import json
import os
import sys
import time
import urllib.request

BASE = os.environ.get("OPENOBSERVE_URL", "http://pi-server.ts.d3fend.cn:8443/observe").rstrip("/")
ORG = os.environ.get("OPENOBSERVE_ORG", "workers")


def _search(sql: str, mins: int, stream: str, stype: str) -> dict:
    now = int(time.time() * 1_000_000)
    body = json.dumps({
        "query": {
            "sql": sql,
            "start_time": now - mins * 60 * 1_000_000,
            "end_time": now,
            "from": 0,
            "size": 30,
        }
    }).encode()
    url = f"{BASE}/api/{ORG}/_search?type={stype}"
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
    import base64
    user = os.environ.get("OPENOBSERVE_USER") or os.environ.get("OPENOBSERVE_ROOT_USER_EMAIL", "")
    pwd = os.environ.get("OPENOBSERVE_PASS") or os.environ.get("OPENOBSERVE_ROOT_USER_PASSWORD", "")
    cred = base64.b64encode(f"{user}:{pwd}".encode()).decode()
    req.add_header("Authorization", f"Basic {cred}")
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read())


def _hits(d: dict) -> list:
    return d.get("hits") or []


def cmd_health(mins: int):
    print(f"== worker 遥测健康（org={ORG} 近 {mins}min）==")
    # OpenObserve 1.3 判例：logs stream 名 "logs"，traces stream 名 "default"
    # OpenObserve 判例：OTLP 落 stream 名 "default"（logs 与 traces 同名不同型）
    for stype, sqlstream in (("logs", "default"), ("traces", "default")):
        col = "service_name"  # OpenObserve 判例：OTLP logs 与 traces 的服务列同为 service_name
        try:
            d = _search(f'SELECT {col}, count(*) AS n FROM "{sqlstream}" GROUP BY {col}', mins, sqlstream, stype)
            rows = _hits(d)
            if not rows:
                print(f"[{stype}] 无数据")
            for r in rows:
                print(f"[{stype}] {(r.get('service_name') or '?'):24s} {r.get('n', 0)}")
        except urllib.error.HTTPError as e:
            print(f"[{stype}] HTTP {e.code}: {e.read().decode()[:200]}")
        except Exception as e:
            print(f"[{stype}] 查询失败: {e}")


def cmd_errors(mins: int):
    d = _search(
        'SELECT service, count(*) AS n FROM "default" WHERE severity_text = \'ERROR\' GROUP BY service',
        mins, "default", "logs",
    )
    print(f"== ERROR 事件 by worker（近 {mins}min）==")
    rows = _hits(d)
    if not rows:
        print("(无 ERROR——或 logs 面未覆盖)")
    for r in rows:
        print(f"  {r.get('service_name', '?'):24s} {r.get('n', 0)}")
    # top 错误消息
    d2 = _search(
        "SELECT body, count(*) AS n FROM \"default\" WHERE severity_text = 'ERROR' GROUP BY body ORDER BY n DESC",
        mins, "default", "logs",
    )
    for r in _hits(d2)[:10]:
        print(f"  [{r.get('n', 0):3d}x] {str(r.get('body', ''))[:120]}")


def cmd_worker(name: str, mins: int):
    d = _search(
        f"SELECT _timestamp, severity_text, body FROM \"default\" WHERE service = '{name}' ORDER BY _timestamp DESC",
        mins, "default", "logs",
    )
    print(f"== {name} 事件流（近 {mins}min）==")
    for r in _hits(d)[:30]:
        ts = time.strftime("%H:%M:%S", time.localtime(r.get("_timestamp", 0) / 1_000_000))
        print(f"  {ts} [{r.get('severity_text', '?')}] {str(r.get('body', ''))[:130]}")


def cmd_q3005(mins: int):
    d = _search(
        "SELECT service, count(*) AS n FROM \"default\" WHERE body LIKE '%q3005%' OR body LIKE '%调用API过于频繁%' GROUP BY service",
        mins, "default", "logs",
    )
    print(f"== quake 限流风暴（近 {mins}min）==")
    rows = _hits(d)
    if not rows:
        print("(无 q3005 记录)")
    for r in rows:
        print(f"  {r.get('service_name', '?'):24s} {r.get('n', 0)}")


def cmd_browse(mins: int):
    """browse 性能面：耗时分布 + 资源状态（owner 裁定：改进须带遥测验证）。"""
    d = _search(
        "SELECT body FROM \"default\" WHERE service_name = 'worker-browser' AND body LIKE '%页面抽取完成%'",
        mins, "default", "logs",
    )
    rows = _hits(d)
    if not rows:
        print("(browse 无日志——jobs 跑过才有)")
        return
    import re
    times = []
    for r in rows:
        m = re.search(r"chars=(\d+)", str(r.get("body", "")))
        if m:
            times.append(int(m.group(1)))
    print(f"browse 完成 {len(rows)} 页; chars: min={min(times) if times else 0} max={max(times) if times else 0}")


def cmd_slow(mins: int):
    d = _search(
        'SELECT service_name, operation_name, duration FROM "default" ORDER BY duration DESC',
        mins, "default", "traces",
    )
    print(f"== 最慢 span（近 {mins}min）==")
    for r in _hits(d)[:15]:
        print(f"  {r.get('service_name', '?'):24s} {r.get('operation_name', '?')[:40]:42s} {r.get('duration', 0) / 1000:.0f}ms")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("cmd", choices=["health", "errors", "worker", "q3005", "slow", "browse"])
    ap.add_argument("name", nargs="?", help="worker 名（cmd=worker 时）")
    ap.add_argument("--mins", type=int, default=60)
    args = ap.parse_args()

    if args.cmd == "health":
        cmd_health(args.mins)
    elif args.cmd == "errors":
        cmd_errors(args.mins)
    elif args.cmd == "worker":
        if not args.name:
            sys.exit("worker 名必填")
        cmd_worker(args.name, args.mins)
    elif args.cmd == "q3005":
        cmd_q3005(args.mins)
    elif args.cmd == "slow":
        cmd_slow(args.mins)
    elif args.cmd == "browse":
        cmd_browse(args.mins)


if __name__ == "__main__":
    main()
