#!/bin/sh
# nu-lint 质量门（nu 脚本目录版——clean/lint.sh 同款收编 deploy/scripts/nu/）
# 判例：只 check 禁 fix——auto-fix 会剥正则引号（'&amp;'→& 语义坏）；
# nu 脚本目录含白名单脚本（run_pipe 沙盒执行面），改动必过此门
set -e
cd "$(dirname "$0")/../../.."
nu-lint check deploy/scripts/nu/
echo "nu-lint gate OK (deploy/scripts/nu/)"
