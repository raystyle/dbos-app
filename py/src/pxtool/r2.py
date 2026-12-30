"""R2 数据面：本机直连（凭据从仓根 .env，永不出现在输出）。"""
from __future__ import annotations

import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]  # dbos-app 仓根（.env 所在）
BUCKET = "dbos-app-data"
NEEDS = ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY")


def load_env() -> dict:
    env = {}
    for line in (REPO / ".env").read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip()
    missing = [k for k in NEEDS if not env.get(k)]
    if missing:
        sys.exit(f"本机 .env 缺: {', '.join(missing)}")
    return env


def client():
    import boto3

    env = load_env()
    return boto3.client(
        "s3",
        endpoint_url=f"https://{env['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=env["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=env["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


def list_keys(prefix: str) -> list[str]:
    """前缀下列全部对象 key。"""
    s3 = client()
    keys: list[str] = []
    token = None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        keys += [o["Key"] for o in page.get("Contents", [])]
        if not page.get("IsTruncated"):
            return keys
        token = page.get("NextContinuationToken")


def get_text(key: str) -> str:
    return client().get_object(Bucket=BUCKET, Key=key)["Body"].read().decode()


def download(key: str, dest: str | Path) -> None:
    client().download_file(BUCKET, key, str(dest))
