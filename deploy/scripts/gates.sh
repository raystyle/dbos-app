#!/bin/sh
# gates.sh —— 全部质量门一键跑(evo 轮2 收口:nu lint/js lint+dryrun/
# cargo test)
# 用法(仓根): ./deploy/scripts/gates.sh        # 全门
#              JS_DRYRUN=1 ./deploy/scripts/gates.sh   # 含 js dryrun(需 CDP)
set -e
cd "$(dirname "$0")/../.."
FAIL=0

echo "== 门1: nu lint =="
deploy/scripts/nu/lint.sh || FAIL=1

echo "== 门2: js lint =="
deploy/scripts/js/lint.sh || FAIL=1

echo "== 门3: cargo test(全 workspace)==="
if cargo test --workspace 2>&1 | grep -qE 'test result: FAILED'; then
  echo "  cargo test 有失败"
  FAIL=1
else
  echo "  cargo test 全绿"
fi

[ "$FAIL" = "0" ] && echo "== 全门绿 ==" || { echo "== 有门红 =="; exit 1; }
