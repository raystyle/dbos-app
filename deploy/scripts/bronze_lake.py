# /// script
# requires-python = ">=3.11"
# dependencies = ["pyiceberg[pyarrow,pyiceberg-core]==0.12.0", "pyarrow==21.0.0", "boto3"]
# ///
#!/usr/bin/env python3
"""bronze-lake —— v2 bronze 直写 Basin 湖写链（dbos-native-v2 裁决第③步）。

worker 侧零 Kafka：Rust worker 产 Parquet 文件（数据列原样），本脚本收尾
信封化 + append commit（PyIceberg 0.12 判例：Bearer token 鉴权 catalog +
loadTable vended-credentials 数据面；commitTable 原子）。Rust 不做主写
（iceberg-rust append-only 不足以主写判例，.research/dbos-native-v2）。

用法（uv 单文件脚本，凭据环境变量）:
  bronze-lake commit <table> <parquet> --batch-id <id> [--workflow-id <id>] \
      [--source <name>] [--source-ref <ref>] [--schema-version <v>] [--create-if-missing]

  table        bronze 表名（bronze namespace 下，如 scan_results）
  parquet      数据 Parquet 文件或目录（Rust worker 产的数据列原样文件）

信封列契约（bronze 层契约模板判例：原样 + 信封，不清洗）:
  源数据列保持不动（string 优先——Databricks bronze 判例），追加:
    _source / _source_ref / _batch_id / _workflow_id / _fetched_at /
    _payload_sha256 / _schema_version / ingest_date(分区键)

幂等: 写前按 _batch_id 预查（同批已 commit 则跳过——at-least-once step
重放安全）；bronze append 语义保留重复供审计（重跑=新 batch_id 才追加）。
"""
import argparse
import hashlib
import json
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

# 层 namespace：缺省 bronze（原契约）；silver/gold 产线经 --namespace 落各自层
NAMESPACE = "bronze"


def env(k: str, default: str = "") -> str:
    return os.environ.get(k, default)


def connect():
    account = env("R2_ACCOUNT_ID")
    bucket = env("R2_BUCKET", "dbos-app-data")
    token = env("CF_CATALOG_TOKEN")
    if not account or not token:
        sys.exit("缺 R2_ACCOUNT_ID / CF_CATALOG_TOKEN（Basin catalog 凭据）")
    uri = f"https://catalog.cloudflarestorage.com/{account}/{bucket}"
    warehouse = f"{account}_{bucket}"
    # 注意：Basin catalog 用 Bearer token 鉴权（token 属性 → auth
    # manager 自动加 Authorization header），不开 rest.sigv4-enabled——
    # PyIceberg 的 SigV4 adapter 会接管签名并丢弃 Bearer
    # （"scheme must be Bearer" 401 判例）；S3 数据面凭据走 loadTable
    # vended-credentials（s3.* 静态键兜底）
    return load_catalog(
        "basin",
        **{
            "type": "rest",
            "uri": uri,
            "warehouse": warehouse,
            "token": token,
            "s3.endpoint": f"https://{account}.r2.cloudflarestorage.com",
            "s3.access-key-id": env("R2_ACCESS_KEY_ID"),
            "s3.secret-access-key": env("R2_SECRET_ACCESS_KEY"),
            "s3.region": "auto",
        },
    )


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("commit", help="信封化 + commitTable")
    c.add_argument("table")
    c.add_argument("parquet", help="数据 parquet 文件或目录（本地路径）")
    c.add_argument("--r2-staging", action="store_true",
                   help="parquet 参数是 R2 staging 键（bronze-staging/<table>/<batch>.parquet），"
                        "先拉到本地 tmp 再 commit（worker-core bronze.rs 调用形）")
    c.add_argument("--batch-id", required=True)
    c.add_argument("--workflow-id", default="")
    c.add_argument("--source", default="")
    c.add_argument("--source-ref", default="")
    c.add_argument("--schema-version", default="1")
    c.add_argument("--namespace", default=NAMESPACE,
                   help="层 namespace（bronze/silver/gold；缺省 bronze）")
    c.add_argument("--create-if-missing", action="store_true",
                   help="表不存在时按数据文件推断建表（首建制用）")
    args = ap.parse_args()

    catalog = connect()
    namespace = args.namespace
    ident = (namespace, args.table)

    # 幂等预查：同 batch_id 已 commit 则跳过（step at-least-once 重放安全）
    try:
        table = catalog.load_table(ident)
        scan = table.scan(row_filter=f"_batch_id = '{args.batch_id}'")
        if scan.count() > 0:
            print(json.dumps({"committed": False, "reason": "batch_id_exists",
                              "batch_id": args.batch_id}))
            return
    except NoSuchTableError:
        if not args.create_if_missing:
            sys.exit(f"表 {ident} 不存在（首建制加 --create-if-missing）")
        table = None

    import pyarrow.parquet as pq
    import pyarrow as pa

    p = Path(args.parquet)
    if args.r2_staging:
        # R2 staging 形：先拉到本地 tmp（boto3 静态键直连 R2 端点）
        import boto3
        from botocore.config import Config
        account = env("R2_ACCOUNT_ID")
        s3 = boto3.client(
            "s3",
            endpoint_url=env("AWS_ENDPOINT") or f"https://{account}.r2.cloudflarestorage.com",
            aws_access_key_id=env("R2_ACCESS_KEY_ID"),
            aws_secret_access_key=env("R2_SECRET_ACCESS_KEY"),
            region_name="auto",
            config=Config(signature_version="s3v4"),
        )
        dest = Path("/tmp") / f"bronze-staging-{args.batch_id}.parquet"
        s3.download_file(env("R2_BUCKET", "dbos-app-data"), args.parquet, str(dest))
        p = dest
        files = [p]
    else:
        files = sorted(p.glob("*.parquet")) if p.is_dir() else [p]
    if not files or not all(f.exists() for f in files):
        sys.exit(f"{args.parquet} 无 parquet 文件")
    now = datetime.now(timezone.utc)
    ingest_date = date.today()

    frames = []
    for f in files:
        t = pq.read_table(f)
        # Polars 0.55 产 string_view 列——pyiceberg 0.12 分区 filter 路径
        # （acero array_filter）无 string_view 内核（linux 轮判例），
        # 统一 cast 回 string
        casts = {
            n: pa.string() for n in t.column_names
            if pa.types.is_string_view(t.schema.field(n).type)
            or pa.types.is_large_string(t.schema.field(n).type)
        }
        if casts:
            new_schema = pa.schema(
                [pa.field(n, casts.get(n, t.schema.field(n).type))
                 for n in t.column_names])
            t = t.cast(new_schema)
        n = t.num_rows
        # 信封列追加：跳过行集已带的同名列（silver 结构化形自带
        # _batch_id/_workflow_id 血缘——保留行集值，不覆盖）
        env_cols = {}
        def _env(name, arr):
            if name not in t.column_names:
                env_cols[name] = arr
        _env("_source", pa.array([args.source] * n, pa.string()))
        _env("_source_ref", pa.array([args.source_ref] * n, pa.string()))
        _env("_batch_id", pa.array([args.batch_id] * n, pa.string()))
        _env("_workflow_id", pa.array([args.workflow_id] * n, pa.string()))
        _env("_fetched_at", pa.array([now] * n, pa.timestamp("us")))
        _env("_payload_sha256", pa.array(
            [hashlib.sha256(f.read_bytes()).hexdigest()] * n, pa.string()))
        _env("_schema_version", pa.array([args.schema_version] * n, pa.string()))
        _env("ingest_date", pa.array([ingest_date] * n, pa.date32()))
        # 原样数据列在前，信封列追加（bronze 不清洗判例）
        frames.append(
            pa.Table.from_arrays(
                list(t.columns) + list(env_cols.values()),
                names=list(t.column_names) + list(env_cols.keys()),
            ))
    data = pa.concat_tables(frames) if len(frames) > 1 else frames[0]

    if table is None:
        from pyiceberg.partitioning import PartitionSpec, PartitionField
        from pyiceberg.transforms import DayTransform
        # pyarrow 类型 → Iceberg 类型（pyiceberg 0.12 官方转换器）
        from pyiceberg.io.pyarrow import _pyarrow_to_schema_without_ids
        from pyiceberg.schema import assign_fresh_schema_ids
        schema = assign_fresh_schema_ids(
            _pyarrow_to_schema_without_ids(data.schema))
        ingest_id = next(f.field_id for f in schema.fields if f.name == "ingest_date")
        spec = PartitionSpec(
            PartitionField(
                source_id=ingest_id, field_id=1000,
                transform=DayTransform(), name="ingest_date_day",
            )
        )
        table = catalog.create_table(ident, schema=schema, partition_spec=spec)
    else:
        # 已有表：确认分区列存在（缺则报错——bronze 分区契约不可漂）
        names = {f.name for f in table.schema().fields}
        missing = [c for c in ["ingest_date"] if c not in names]
        if missing:
            sys.exit(f"表缺分区列 {missing}（bronze 契约漂移，人工介入）")

    # commit（PyIceberg append：commitTable 原子；conflict 自动重试）
    table.append(data)
    snapshot = table.current_snapshot()
    print(json.dumps({
        "committed": True,
        "table": f"{namespace}.{args.table}",
        "batch_id": args.batch_id,
        "rows": data.num_rows,
        "snapshot_id": snapshot.snapshot_id if snapshot else None,
    }))


if __name__ == "__main__":
    main()
