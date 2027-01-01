# /// script
# requires-python = ">=3.11"
# dependencies = ["boto3", "pydantic>=2.7"]
# ///
#!/usr/bin/env python3
"""px-r2 —— 本机从 R2 直取 dbos-app 扫描产物（零 ssh 中转）。

用法（deploy/scripts/px 内部调用；也可直用）:
  px-r2 list [prefix]         # 列 R2 scan/ 产物
  px-r2 fetch <prefix> [dir]  # 取回该前缀全部 .txt/.json 到本地
凭据从进程环境（R2_ACCOUNT_ID/R2_ACCESS_KEY_ID/R2_SECRET_ACCESS_KEY；
由 px 主脚本 sops exec-env 注入）。

pydantic 规范（owner 裁定 2027-01-02）：px 家族 Python 面统一
pydantic 模型——配置/行/响应三类模型，运行时校验替代散 dict。
"""
import json
import os
import sys
from pathlib import Path
from typing import Optional

import boto3
from pydantic import BaseModel, Field, field_validator


class R2Config(BaseModel):
    """R2 连接配置（与 Rust worker-core::config::R2Config 同形）。"""

    account_id: str = Field(min_length=1)
    access_key_id: str = Field(min_length=1)
    secret_access_key: str = Field(min_length=1)
    bucket: str = "dbos-app-data"
    region: str = "auto"

    @property
    def endpoint_url(self) -> str:
        return f"https://{self.account_id}.r2.cloudflarestorage.com"

    @classmethod
    def from_env(cls) -> "R2Config":
        return cls(
            account_id=os.environ.get("R2_ACCOUNT_ID", ""),
            access_key_id=os.environ.get("R2_ACCESS_KEY_ID", ""),
            secret_access_key=os.environ.get("R2_SECRET_ACCESS_KEY", ""),
            bucket=os.environ.get("R2_BUCKET", "dbos-app-data"),
        )


class R2Object(BaseModel):
    """一个 R2 对象条目（list 面）。"""

    key: str
    size: int
    last_modified: str


def client(cfg: R2Config):
    return boto3.client(
        "s3",
        endpoint_url=cfg.endpoint_url,
        aws_access_key_id=cfg.access_key_id,
        aws_secret_access_key=cfg.secret_access_key,
        region_name=cfg.region,
    )


def list_objects(cfg: R2Config, s3, prefix: str) -> list[R2Object]:
    """分页列对象（NextContinuationToken 判例——R2 的 token 键名）。"""
    out: list[R2Object] = []
    token: Optional[str] = None
    while True:
        kw = {"Bucket": cfg.bucket, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        for o in resp.get("Contents", []):
            out.append(R2Object(
                key=o["Key"], size=o["Size"],
                last_modified=str(o["LastModified"]),
            ))
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
        if not token:
            break
    return out


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        cfg = R2Config.from_env()
    except Exception as e:
        sys.exit(f"R2 凭据缺键（环境变量）: {e}")
    s3 = client(cfg)

    if cmd == "list":
        prefix = sys.argv[2] if len(sys.argv) > 2 else "scan/"
        for obj in list_objects(cfg, s3, prefix):
            print(f"{obj.key}  {obj.size}B  {obj.last_modified}")
    elif cmd == "fetch":
        prefix = sys.argv[2]
        out_dir = Path(sys.argv[3] if len(sys.argv) > 3 else "px-data")
        out_dir.mkdir(parents=True, exist_ok=True)
        objs = [o for o in list_objects(cfg, s3, f"scan/{prefix}") if o.key.endswith((".txt", ".json"))]
        if not objs:
            sys.exit(f"scan/{prefix}* 无产物")
        for obj in objs:
            dest = out_dir / Path(obj.key).name
            s3.download_file(cfg.bucket, obj.key, str(dest))
            print(f"  {dest}  {obj.size}B")
        for f in sorted(out_dir.glob("*.analysis.json")):
            print(f"\n=== {f.name} ===")
            print(f.read_text())
    elif cmd == "json":
        # 机读面：list 结果 JSON 输出（px 主脚本消费）
        prefix = sys.argv[2] if len(sys.argv) > 2 else "scan/"
        print(json.dumps([o.model_dump() for o in list_objects(cfg, s3, prefix)], ensure_ascii=False))
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
