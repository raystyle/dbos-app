#!/bin/sh
# js-lint 质量门（owner 裁定 2027-01-02「lint js dryrun 测试 js」——
# 与 deploy/scripts/nu/lint.sh 同款收编）
# 面①语法 lint：node --check（解析级——语法错零容忍）
# 面②dryrun：黑白名单形校验（script 名穿越/扩展名）+ CDP 端点可达预检
set -e
cd "$(dirname "$0")/../../.."
FAIL=0
for f in deploy/scripts/js/*.js; do
  if node --check "$f" 2>/dev/null; then
    echo "  ok $f"
  else
    echo "  FAIL $f"
    node --check "$f" 2>&1 | head -3
    FAIL=1
  fi
done
[ "$FAIL" = "0" ] && echo "js-lint gate OK (syntax)"

# 面③dryrun 冒烟（CDP_HTTP 可达时——chrome 容器面；本机无 chrome 跳过）
if [ -n "${JS_DRYRUN:-}" ]; then
  node "$(dirname "$0")/dryrun.js" || { echo "dryrun FAIL"; exit 1; }
  echo "js-lint gate OK (dryrun)"
fi
exit $FAIL
