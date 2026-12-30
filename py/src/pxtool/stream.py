"""流订阅面：scan-results 热层经 control API 订阅（OCF 已在 control 侧解码）。"""
from __future__ import annotations


def consume(topic: str = "scan-results", fetch_offset: int = 0, max_wait_ms: int = 5000):
    """兼容旧签名：经 control /api/v1/scan/results 订阅（job 过滤走 results()）。"""
    from . import remote

    v = remote.results(offset=fetch_offset)
    return v.get("rows", [])


def results(job: str | None = None, offset: int = 0) -> dict:
    """订阅任务结果（job_id 或 workflow_id 过滤；返回含 next_offset 游标）。"""
    from . import remote

    return remote.results(job=job, offset=offset)


def to_polars(records: list[dict]):
    """记录 → DataFrame（列即 scan-results value 字段）。"""
    import polars as pl

    return pl.DataFrame(records)
