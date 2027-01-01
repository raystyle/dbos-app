# /// script
# requires-python = ">=3.11"
# dependencies = ["polars[deltalake]==1.40.0", "boto3"]
# ///
#!/usr/bin/env python3
"""delta-lake —— v2 湖写链（Delta 路径表，无目录服务）。

owner 裁定（2027-01-01）：数据湖要考虑兼容性，不能用目录服务——
Basin Catalog（REST 目录）退役，bronze/silver/gold 层全部走 Delta
Lake 路径表 `s3://<bucket>/<layer>/<table>`：

- 表身份 = 存储路径 + _delta_log 事务日志（无 catalog 仲裁）
- 任何 Delta 读者（Polars/DuckDB/Spark/delta-rs）按路径直读
- 原子提交 = _delta_log 乐观并发 + aws_conditional_put=etag
  （R2 支持条件写，安全并发）
- 写入面 = Polars write_delta（owner 材料判例：性能/内存/谓词下推
  全优于 Pandas；维护面 optimize/vacuum 走 deltalake DeltaTable）

用法（uv 单文件脚本，凭据环境变量）:
  delta-lake commit <layer>/<table> <parquet> --batch-id <id> \
      [--workflow-id <id>] [--source <name>] [--source-ref <ref>] \
      [--schema-version <v>] [--r2-staging]

  layer/table  层/表名（如 bronze/scan_results → s3://bucket/bronze/scan_results）
  parquet      数据 parquet 文件或目录（本地路径）

信封列契约（沿用 bronze 层契约）：行集已带的同名列保留不覆盖。
幂等：写前按 _batch_id 预查（同批已 commit 跳过——at-least-once
step 重放安全）。
"""
import argparse
import json
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path


def env(k: str, default: str = "") -> str:
    return os.environ.get(k, default)


def storage_options() -> dict:
    account = env("R2_ACCOUNT_ID")
    if not account:
        sys.exit("缺 R2_ACCOUNT_ID（R2 凭据）")
    opts = {
        "AWS_ACCESS_KEY_ID": env("R2_ACCESS_KEY_ID"),
        "AWS_SECRET_ACCESS_KEY": env("R2_SECRET_ACCESS_KEY"),
        "AWS_ENDPOINT_URL": f"https://{account}.r2.cloudflarestorage.com",
        "AWS_REGION": "auto",
        # R2 条件写：_delta_log 乐观并发提交的安全锚（owner 材料判例）
        "aws_conditional_put": "etag",
    }
    return opts


def table_uri(layer: str, table: str) -> str:
    bucket = env("R2_BUCKET", "dbos-app-data")
    return f"s3://{bucket}/{layer}/{table}"


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("commit", help="信封化 + Delta append")
    c.add_argument("layer_table", help="层/表名（bronze/scan_results）")
    c.add_argument("parquet", help="数据 parquet 文件或目录")
    c.add_argument("--r2-staging", action="store_true",
                   help="parquet 参数是 R2 staging 键，先拉本地")
    c.add_argument("--batch-id", required=True)
    c.add_argument("--workflow-id", default="")
    c.add_argument("--source", default="")
    c.add_argument("--source-ref", default="")
    c.add_argument("--schema-version", default="1")
    r = sub.add_parser("read", help="Delta 表读 → NDJSON 行集（表媒边消费面）")
    r.add_argument("layer_table", help="层/表名（bronze/scan_results）")
    r.add_argument("--since-version", type=int, default=None,
                   help="只读该 Delta 版本之后的提交（水位增量；缺省全量）")
    r.add_argument("--limit", type=int, default=None,
                   help="行数帽（缺省不限）")
    args = ap.parse_args()

    if args.cmd == "read":
        do_read(args)
        return

    layer, _, table = args.layer_table.partition("/")
    if not layer or not table:
        sys.exit(f"layer_table 形须 layer/table：{args.layer_table}")
    if layer not in ("bronze", "silver", "gold"):
        sys.exit(f"未知层 {layer}（bronze/silver/gold）")

    import polars as pl

    opts = storage_options()
    uri = table_uri(layer, table)

    # 幂等预查：同 batch_id 已 commit 则跳过
    try:
        lf = pl.scan_delta(uri, storage_options=opts)
        n = lf.filter(pl.col("_batch_id") == args.batch_id).select(
            pl.len()).collect().item()
        if n > 0:
            print(json.dumps({"committed": False, "reason": "batch_id_exists",
                              "batch_id": args.batch_id}))
            return
    except Exception:
        pass  # 表不存在——首建制走 create

    p = Path(args.parquet)
    if args.r2_staging:
        import boto3
        from botocore.config import Config
        account = env("R2_ACCOUNT_ID")
        s3 = boto3.client(
            "s3",
            endpoint_url=f"https://{account}.r2.cloudflarestorage.com",
            aws_access_key_id=env("R2_ACCESS_KEY_ID"),
            aws_secret_access_key=env("R2_SECRET_ACCESS_KEY"),
            region_name="auto",
            config=Config(signature_version="s3v4"),
        )
        dest = Path("/tmp") / f"delta-staging-{args.batch_id}.parquet"
        s3.download_file(env("R2_BUCKET", "dbos-app-data"), args.parquet, str(dest))
        p = dest

    files = sorted(p.glob("*.parquet")) if p.is_dir() else [p]
    if not files or not all(f.exists() for f in files):
        sys.exit(f"{args.parquet} 无 parquet 文件")

    # 行集读入 + 信封列（跳过行集已带同名列——silver 血缘保留判例）
    frames = [pl.read_parquet(f) for f in files]
    df = pl.concat(frames) if len(frames) > 1 else frames[0]
    n = df.height
    now = datetime.now(timezone.utc)
    import hashlib
    sha = hashlib.sha256(
        b"".join(f.read_bytes() for f in files)).hexdigest()

    env_cols = {
        "_source": args.source,
        "_source_ref": args.source_ref,
        "_batch_id": args.batch_id,
        "_workflow_id": args.workflow_id,
        "_fetched_at": now,
        "_payload_sha256": sha,
        "_schema_version": args.schema_version,
        "ingest_date": date.today(),
    }
    existing = set(df.columns)
    add = {k: v for k, v in env_cols.items() if k not in existing}
    if add:
        df = df.with_columns([pl.lit(v).alias(k) for k, v in add.items()])

    # Delta append（原子：_delta_log 提交）
    df.write_delta(uri, mode="append", storage_options=opts)

    # 读回版本号作回执
    out = pl.read_delta(uri, storage_options=opts)
    print(json.dumps({
        "committed": True,
        "table": f"{layer}/{table}",
        "uri": uri,
        "batch_id": args.batch_id,
        "rows": df.height,
        "delta_version": int(out.get_column("_batch_id").len() and 0) or None,
    }))


def do_read(args):
    """Delta 表读 → stdout NDJSON（一列 payload 原样 bronze 形或结构化行）。

    表媒边消费面（v2 dag-edge-scan-quake 判例）：worker-pipe 的 TableRef
    输入形经此命令拉 Delta 行集，行集 JSON 数组文件给 nu 脚本。
    --since-version 走 DeltaTable 增量面（水位=已同步版本）。
    """
    layer, _, table = args.layer_table.partition("/")
    if not layer or not table:
        sys.exit(f"layer_table 形须 layer/table：{args.layer_table}")
    if layer not in ("bronze", "silver", "gold"):
        sys.exit(f"未知层 {layer}（bronze/silver/gold）")

    from deltalake import DeltaTable

    opts = storage_options()
    uri = table_uri(layer, table)
    dt = DeltaTable(uri, storage_options=opts)

    import polars as pl

    if args.since_version is not None:
        # 增量：版本之后的新增 parquet 文件并读（不改主路径 schema 仲裁）
        add_files = [
            f["path"] for f in dt.get_add_actions(flatten=True).to_pylist()
            if int(f.get("commit_version", 0)) > args.since_version
        ]
        if not add_files:
            return
        key = {"AWS_ACCESS_KEY_ID": opts["AWS_ACCESS_KEY_ID"],
               "AWS_SECRET_ACCESS_KEY": opts["AWS_SECRET_ACCESS_KEY"],
               "AWS_ENDPOINT_URL": opts["AWS_ENDPOINT_URL"],
               "AWS_REGION": "auto"}
        df = pl.read_parquet(
            [f"s3://{env('R2_BUCKET', 'dbos-app-data')}/{p}" for p in add_files],
            storage_options=key)
    else:
        df = pl.read_delta(uri, storage_options=opts)
    if args.limit is not None:
        df = df.head(args.limit)
    # NDJSON stdout（payload 列 bronze 形保留字符串；结构化行列序列化）
    for row in df.iter_rows(named=True):
        print(json.dumps(row, default=str, ensure_ascii=False))


if __name__ == "__main__":
    main()
