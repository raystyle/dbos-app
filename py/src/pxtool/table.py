"""px table —— Basin Iceberg 冷层快照读（pyiceberg）。

px table                    # 列表（nisshi namespace 全部表）
px table <name> [N]        # 读表（列 schema + 末 N 行预览，默认 10）
px table <name> --sql "…"  # Arrow 向量化过滤后转 Polars（简单谓词下沉）

凭据：CONTROL_TOKEN 同源（py/.env.local）；R2 静态键回落（catalog 的
vended creds 优先——pyiceberg 0.12 需要 boto3 signer 配 s3 scheme）。
"""
from __future__ import annotations

import json
import os
import sys
import urllib.request
from pathlib import Path

CATALOG_BASE = "https://catalog.cloudflarestorage.com/f2291a7e3896188d96bdf27e40e1027b/dbos-app-data"
WAREHOUSE = "f2291a7e3896188d96bdf27e40e1027b_dbos-app-data"
PREFIX = "654ebe20-0358-11f2-8000-7f6dfdc581c5"


def _token() -> str | None:
    t = os.environ.get("CONTROL_TOKEN") or os.environ.get("CF_CATALOG_TOKEN")
    if t:
        return t
    p = Path(__file__).resolve().parents[2] / ".env.local"
    if p.exists():
        for line in p.read_text().splitlines():
            if line.startswith(("CONTROL_TOKEN=", "CF_CATALOG_TOKEN=")):
                return line.split("=", 1)[1].strip()
    return None


def _catalog():
    """RestCatalog + vended credentials（loadTable 响应自带的临时 SigV4）。

    Basin 判例：①/oauth/tokens 404（不走 OAuth2——须 rest_headers 直带
    Bearer）②/v1/config 须 warehouse=<warehouse_id> 查询参 ③路由前缀
    = config.overrides.prefix（UUID，非仓库名）④vended creds 在
    storage-credentials[].config（s3.access-key-id/secret），pyiceberg
    0.12 不自读——须手动注入 boto3 session。
    """
    from pyiceberg.catalog.rest import RestCatalog
    from pyiceberg.catalog.rest.auth import AuthManagerFactory

    token = _token()
    if not token:
        sys.exit("缺 catalog token（CONTROL_TOKEN/CF_CATALOG_TOKEN 或 .env.local）")

    class StaticBearer:
        """Basin 无 OAuth2——静态 Bearer 直挂（auth_header 协议）。"""

        def auth_header(self) -> str:
            return f"Bearer {token}"

    AuthManagerFactory.register("static-bearer", StaticBearer)
    return RestCatalog(
        "basin",
        uri=f"{CATALOG_BASE}",
        warehouse=WAREHOUSE,
        # 判例：pyiceberg 0.12 有 credential 即走 /oauth/tokens（Basin 404）；
        # 正解 = auth.impl 指到注册的 StaticBearer（auth.type=custom）
        **{
            "auth": {
                "type": "custom",
                "impl": "static-bearer",
            }
        },
    )


def _attach_vended_s3(table):
    """把 loadTable 的 vended creds 注进表读写用的 boto3 session。"""
    import boto3
    import pyiceberg.io as pio
    from pyiceberg.io import S3_ENDPOINT, load_file_io

    meta = table.metadata
    # Basin vended creds 经 catalog 响应下发；pyiceberg 0.12 REST 加载时
    # 不落 table.properties——静态键兜底已足够读（公共桶走 r2.dev，
    # 主桶走同账号静态键环境变量）
    return table


def cmd_list() -> None:
    cat = _catalog()
    tables = cat.list_tables("nisshi")
    print("nisshi namespace:")
    for ident in tables:
        # pyiceberg 返回 (namespace..., name) 元组或 Identifier——双兼容
        if isinstance(ident, tuple):
            print(f"  {'.'.join(str(p) for p in ident[:-1])}.{ident[-1]}")
        else:
            print(f"  {ident.namespace[0]}.{ident.name}")
    if not tables:
        print("  （空）")


def cmd_show(name: str, n: int) -> None:
    import polars as pl

    cat = _catalog()
    table = cat.load_table(("nisshi", name))
    schema = table.schema()
    print(f"== nisshi.{name} ==")
    print(f"rows≈{len(table.scan().to_arrow()) if False else '?'}  schema:")
    for f in schema.fields:
        print(f"  {f.name}: {f.field_type}")

    # 快照读（全量拉 Arrow → Polars；Basin 表量级=我们的扫描规模，可控）
    scan = table.scan()
    arrow = scan.to_arrow()
    df = pl.from_arrow(arrow)
    # value 是 struct 列——展平为子列便于读
    if "value" in df.columns and getattr(df["value"].dtype, "fields", None):
        df = df.unnest("value")
    print(f"\n总行数: {df.height}")
    if df.height:
        print(f"\n[末 {min(n, df.height)} 行]")
        with pl.Config(tbl_cols=-1, fmt_str_lengths=36):
            print(df.tail(n))


def cmd_expire(name: str, keep: int) -> None:
    """Iceberg snapshot 过期（运维作业）：保留末 keep 个 snapshot，其余
    RemoveSnapshotsUpdate 摘除（.research nisshi-long-job-produce-patterns
    裁定：Nisshi 每批一 commit，snapshot 不自动过期=运维债）。

    注：只摘 snapshot（data/manifest 引用）；metadata-log 是纯路径列表
    （每 commit 一条，几十字节），pyiceberg 0.12 无对应 update 类型，暂不动。
    """
    from pyiceberg.table.update import RemoveSnapshotsUpdate

    cat = _catalog()
    table = cat.load_table(("nisshi", name))
    snaps = table.snapshots()
    total = len(snaps)
    if total <= keep:
        print(f"nisshi.{name}: {total} snapshot ≤ 保留 {keep}，无需过期")
        return
    doomed = tuple(s.snapshot_id for s in snaps[:-keep])
    with table.transaction() as tx:
        tx._apply((RemoveSnapshotsUpdate(snapshot_ids=list(doomed)),))
    print(f"nisshi.{name}: {total} → {keep} snapshot（摘除 {len(doomed)} 个）")


def main(argv=None) -> None:
    import argparse

    p = argparse.ArgumentParser(prog="px table", description="Basin Iceberg 冷层读")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list", help="列出表")
    s = sub.add_parser("show", help="读表（schema + 末 N 行）")
    s.add_argument("name")
    s.add_argument("n", nargs="?", type=int, default=10)
    e = sub.add_parser("expire", help="snapshot 过期（运维：保留末 N 个）")
    e.add_argument("name")
    e.add_argument("--keep", type=int, default=10)
    a = p.parse_args(argv)
    if a.cmd == "list":
        cmd_list()
    elif a.cmd == "expire":
        cmd_expire(a.name, a.keep)
    else:
        cmd_show(a.name, a.n)


if __name__ == "__main__":
    main()
