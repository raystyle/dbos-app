# /// script
# requires-python = ">=3.9"
# dependencies = ["boto3"]
# ///
#!/usr/bin/env python3
"""px-r2 —— 本机从 R2 直取 dbos-app 扫描产物（零 ssh 中转）。

用法（deploy/scripts/px 内部调用；也可直用）:
  px-r2 list [prefix]         # 列 R2 scan/ 产物
  px-r2 fetch <prefix> [dir]  # 取回该前缀全部 .txt/.json 到本地
凭据从仓根 .env（R2_ACCOUNT_ID/R2_ACCESS_KEY_ID/R2_SECRET_ACCESS_KEY）。
"""
import json
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]  # 仓根（.env 所在）


def load_env():
    env = {}
    for line in (REPO / ".env").read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip()
    for need in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"):
        if not env.get(need):
            sys.exit(f"本机 .env 缺 {need}")
    return env


def client(env):
    import boto3
    return boto3.client(
        "s3",
        endpoint_url=f"https://{env['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=env["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=env["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    bucket = os.environ.get("R2_BUCKET", "dbos-app-data")
    s3 = client(load_env())

    if cmd == "list":
        prefix = sys.argv[2] if len(sys.argv) > 2 else "scan/"
        for obj in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", []):
            print(f"{obj['Key']}  {obj['Size']}B  {obj['LastModified']}")
    elif cmd == "fetch":
        prefix = sys.argv[2]
        out_dir = Path(sys.argv[3] if len(sys.argv) > 3 else "px-data")
        out_dir.mkdir(parents=True, exist_ok=True)
        n = 0
        for obj in s3.list_objects_v2(Bucket=bucket, Prefix=f"scan/{prefix}").get("Contents", []):
            dest = out_dir / Path(obj["Key"]).name
            s3.download_file(bucket, obj["Key"], str(dest))
            print(f"  {dest}  {obj['Size']}B")
            n += 1
        if not n:
            sys.exit(f"scan/{prefix}* 无产物")
        for f in sorted(out_dir.glob("*.analysis.json")):
            print(f"\n=== {f.name} ===")
            print(f.read_text())
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
