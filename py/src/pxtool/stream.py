"""流订阅面：scan-results topic 消费（热层直读，经 ssh nisshi cat consume）。"""
from __future__ import annotations

import json
import shlex
import subprocess

DATA_TOPIC = "scan-results"
PI = "ubuntu@pi-server"


def consume(topic: str = DATA_TOPIC, fetch_offset: int = 0, max_wait_ms: int = 5000) -> list[dict]:
    """订阅 topic（nisshi cat consume 经 ssh；--fetch-offset 支持续订）。

    判例：consume 每批输出一行 JSON 数组（[{key, value}, ...]）——value
    已由 nisshi 解 OCF 为 JSON 对象。
    """
    args = (f"nisshi cat consume {topic} --schema-registry file:///schema "
            f"--fetch-offset {fetch_offset} --max-wait-time-ms {max_wait_ms}")
    cmd = f"docker exec dbos-nisshi sh -c {shlex.quote(args)} 2>/dev/null"
    r = subprocess.run(["ssh", PI, cmd], capture_output=True, text=True, timeout=60)
    records: list[dict] = []
    for line in r.stdout.splitlines():
        line = line.strip()
        if not line.startswith("["):
            continue
        try:
            batch = json.loads(line)
        except json.JSONDecodeError:
            continue
        for rec in batch:
            if isinstance(rec.get("value"), dict):
                records.append(rec["value"])
    return records


def to_polars(records: list[dict]):
    """消费记录 → DataFrame（列即 scan.avsc value 字段）。"""
    import polars as pl

    return pl.DataFrame(records)
