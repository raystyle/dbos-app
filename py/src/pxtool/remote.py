"""控制面：control REST API（http://pi-server:8800）。

正位裁定（2026-12-31）：px 控制全走 API 非 ssh——submit/jobs/status/
cancel/resume/rerun/receipts 全部 REST，结果订阅走 /api/v1/scan/results
（热层 Avro 流经 control 解 OCF）。

凭据：CONTROL_TOKEN 环境变量；缺省回落本地 `py/.env.local`
（owner 裁定 2026-12-31：此回落保留——本地开发面；生产凭据
统一走 deploy/secrets.enc.env / secrets.yaml 的 sops exec-env 道）
（gitignore，CONTROL_TOKEN=... 形）。
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

CONTROL_URL = os.environ.get("CONTROL_URL", "http://pi-server:8800")


def _token() -> str | None:
    t = os.environ.get("CONTROL_TOKEN")
    if t:
        return t
    # 本地凭据文件（不入 git；形 CONTROL_TOKEN=xxx）
    p = Path(__file__).resolve().parents[2] / ".env.local"
    if p.exists():
        for line in p.read_text().splitlines():
            if line.startswith("CONTROL_TOKEN="):
                return line.split("=", 1)[1].strip()
    return None


def _api(method: str, path: str, body: dict | None = None, timeout: int = 30) -> dict:
    req = urllib.request.Request(CONTROL_URL + path, method=method)
    t = _token()
    if t:
        req.add_header("Authorization", f"Bearer {t}")
    data = json.dumps(body).encode() if body is not None else None
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, data, timeout=timeout) as r:
            txt = r.read().decode()
            return json.loads(txt) if txt else {}
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")[:300]
        sys.exit(f"API {e.code} {method} {path}: {detail}")
    except urllib.error.URLError as e:
        sys.exit(f"API 不可达 {CONTROL_URL}（vpn/服务挂？）: {e.reason}")


# ---------------- 任务动词（submit / status / pause / resume / rerun） ----------------

def submit(targets: list[str], rate: int = 5, extras: list[str] | None = None,
           timeout_secs: int = 10, chunk_size: int | None = None,
           content: bool = False, paths: list[str] | None = None) -> dict:
    """投递扫描任务（scan topic 经 control produce），返回含 workflow_id_hint。"""
    body: dict = {"targets": targets, "rate": rate, "timeout_secs": timeout_secs}
    if extras:
        body["extras"] = extras
    if chunk_size:
        body["chunk_size"] = chunk_size
    if content:
        body["content"] = True
    if paths:
        body["paths"] = paths
    return _api("POST", "/api/v1/scan/jobs", body)


def jobs(limit: int = 10) -> list[tuple[str, str]]:
    """[(workflow_id, status)] 最近扫描工作流。"""
    v = _api("GET", f"/api/v1/workflows?prefix=scan:&limit={limit}")
    return [(r["workflow_id"], r["status"]) for r in v.get("workflows", [])]


def status(wf_id: str) -> str:
    return _api("GET", f"/api/v1/workflows/{wf_id}").get("status", "?")


def error_of(wf_id: str) -> str:
    return _api("GET", f"/api/v1/workflows/{wf_id}").get("error") or "（无错误详情）"


def pause(wf_id: str) -> dict:
    """暂停 = DBOS cancel（步进边界停，可 resume 续）。"""
    return _api("POST", f"/api/v1/workflows/{wf_id}/cancel")


def resume(wf_id: str) -> dict:
    return _api("POST", f"/api/v1/workflows/{wf_id}/resume")


def rerun(wf_id: str) -> dict:
    """重复任务 = fork 全量重放（同 inputs 从 step 0 重跑，新 workflow_id）。"""
    return _api("POST", f"/api/v1/workflows/{wf_id}/rerun")


def receipt(wf_id: str) -> dict | None:
    """scan-done 回执（汇总元数据）；未到（任务未完成）返回 None。"""
    try:
        return _api("GET", f"/api/v1/scan/receipts?id={wf_id}")
    except SystemExit:
        return None


# ---------------- 结果订阅（热层流经 control） ----------------

def results(job: str | None = None, offset: int = 0, limit: int | None = None) -> dict:
    """订阅任务结果：{rows, count, next_offset}。job 支持 job_id 或 workflow_id。"""
    q = f"?offset={offset}"
    if job:
        q += f"&job={job}"
    if limit:
        q += f"&limit={limit}"
    return _api("GET", f"/api/v1/scan/results{q}", timeout=60)


def share(path: str, ttl_secs: int = 604800, private: bool = False) -> dict:
    """文件 → R2 → 共享 URL（control 内置分享道）。

    缺省公共桶 dbos-app-public（r2.dev 稳定直链，不过期）；
    private=True 走主桶 presign（ttl 秒限时签名链接）。
    """
    p = Path(path)
    data = p.read_bytes()
    q = f"?name={p.name}" + (f"&ttl_secs={ttl_secs}&private=1" if private else "")
    req = urllib.request.Request(CONTROL_URL + f"/api/v1/artifacts/share{q}", method="POST")
    t = _token()
    if t:
        req.add_header("Authorization", f"Bearer {t}")
    req.add_header("Content-Type", "application/octet-stream")
    try:
        with urllib.request.urlopen(req, data=data, timeout=120) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        sys.exit(f"API {e.code} POST share: {e.read().decode(errors='replace')[:300]}")
    except urllib.error.URLError as e:
        sys.exit(f"API 不可达 {CONTROL_URL}: {e.reason}")


def watch(wf_id: str, poll_s: int = 5, on_tick=None) -> str:
    """轮询到终态；返回 SUCCESS/ERROR（ERROR 时错误已打印）。"""
    while True:
        st = status(wf_id)
        if st == "SUCCESS":
            return st
        if st in ("ERROR", "CANCELLED"):
            print(f"\n{st}: {error_of(wf_id)}")
            return st
        if on_tick:
            on_tick(st)
        time.sleep(poll_s)
