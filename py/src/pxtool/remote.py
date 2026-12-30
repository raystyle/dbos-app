"""远程任务面：ssh 到 pi-server 投递 scan 任务 / 查 DBOS 状态。"""
from __future__ import annotations

import json
import shlex
import subprocess
import time

PI = "ubuntu@pi-server"
PSQL = "docker exec dbos-postgres psql -U dbos -d dbos -t -A -c"


def _ssh(cmd: str, timeout: int = 60) -> str:
    r = subprocess.run(
        ["ssh", PI, cmd], capture_output=True, text=True, timeout=timeout, check=False
    )
    if r.returncode != 0:
        raise SystemExit(f"ssh 失败: {r.stderr.strip()[:300]}")
    return r.stdout.strip()


def submit(targets: list[str], rate: int = 5, extras: list[str] | None = None) -> str:
    """投递 scan 任务（经 nisshi），返回投递回执行。

    判例：payload 一律 base64 过 ssh——嵌套引号（shlex.quote 单引号 ×
    sh -c '...' 外层单引号）必打穿（Unterminated quoted string 判例）。
    """
    import base64
    payload = json.dumps(
        {"key": f"px-{int(time.time())}",
         "value": {"targets": targets, "rate": rate, "extras": extras or []}},
        ensure_ascii=False,
    )
    b64 = base64.b64encode(payload.encode()).decode()
    cmd = (f"docker exec dbos-nisshi sh -c "
           f"\"echo {b64} | base64 -d | nisshi cat produce scan -\"")
    return _ssh(cmd)


def jobs(limit: int = 10) -> list[tuple[str, str]]:
    """[(workflow_id, status)] 最近扫描工作流。"""
    out = _ssh(f"{PSQL} \"SELECT workflow_uuid, status FROM workflow_status "
               f"WHERE workflow_uuid LIKE 'scan:%' "
               f"ORDER BY created_at DESC LIMIT {limit}\"")
    return [tuple(l.split("|")) for l in out.splitlines() if "|" in l]


def status(wf_id: str) -> str:
    return _ssh(f"{PSQL} \"SELECT status FROM workflow_status "
               f"WHERE workflow_uuid='{wf_id}'\"")


def error_of(wf_id: str) -> str:
    return _ssh(f"{PSQL} \"SELECT LEFT(error, 400) FROM operation_outputs "
               f"WHERE workflow_uuid='{wf_id}' AND error IS NOT NULL\"")


def watch(wf_id: str, poll_s: int = 5, on_tick=None) -> str:
    """轮询到终态；返回 SUCCESS/ERROR（ERROR 时错误已打印）。"""
    while True:
        st = status(wf_id)
        if st == "SUCCESS":
            return st
        if st == "ERROR":
            print(f"ERROR: {error_of(wf_id)}")
            return st
        if on_tick:
            on_tick(st)
        time.sleep(poll_s)
