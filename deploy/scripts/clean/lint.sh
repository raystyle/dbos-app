#!/bin/sh
# nu-lint 质量门（用户指定 wvhulle/nu-lint）：脚本改动必过
# 判例：只 check 禁 fix——auto-fix 会剥正则引号（'&amp;'→& 语义坏）
set -e
cd "$(dirname "$0")/../../.."
nu-lint check deploy/scripts/clean/
echo "nu-lint gate OK"
