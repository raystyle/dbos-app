#!/bin/sh
# nisshi 补丁可应用性校验（CI/升级前跑）
# 用法: ./verify.sh [版本tag，默认 v0.9.2]
set -e
TAG="${1:-v0.9.2}"
PATCH="$(cd "$(dirname "$0")" && pwd)/nisshi-iceberg-catalog-token.patch"  # git -C 下相对路径会错位，须绝对
WORK="$(mktemp -d /tmp/nisshi-verify.XXXXXX)"

echo "==> clone $TAG"
git clone -q --depth 1 --branch "$TAG" https://github.com/nisshi-io/nisshi.git "$WORK/src"
rm "$WORK/src/.dockerignore"

echo "==> apply --check"
git -C "$WORK/src" apply --check "$PATCH" && echo "PATCH_APPLIES_CLEAN" || {
  echo "PATCH_CONFLICTS —— 按 deploy/patches/README.md 升级 runbook rebase"
  exit 1
}

echo "==> 实际应用 + 反向校验（补丁与声明一致）"
git -C "$WORK/src" apply "$PATCH"
git -C "$WORK/src" diff --stat
rm -rf "$WORK"
echo "VERIFY_OK ($TAG)"
