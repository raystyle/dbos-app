#!/usr/bin/env bash
# dbos-app 生产栈启停（sops 包装道）：
#   ./deploy/up.sh up -d --wait     # 常用：起全栈
#   ./deploy/up.sh ps               # 透传任意 compose 子命令
#
# 凭据流：git 收 deploy/secrets.enc.env（值逐项 AES256_GCM）→ sops exec-env
# 解密注入本进程环境 → docker compose ${VAR} 插值（shell 环境优先级最高，
# 压过 --env-file 与 .env 文件）→ 明文零落盘。
#
# 判例（.research/sops-env-encryption）：
# - compose secrets: FIFO 形禁用（docker/compose#11656 挂死）——exec-env 是正道
# - exec-env 的命令必须是单个字符串（sops 用 /bin/sh -c 跑，#1469）
# - 加密文件扩展名必须 .env 结尾（sops 按扩展名判 dotenv）
# - 本机明文 ~/dbos-app/.env 已删：compose 插值回落链里它不再补位

set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -f deploy/secrets.enc.env ]; then
  echo "缺 deploy/secrets.enc.env（sops 加密版凭据）" >&2
  exit 1
fi
if ! command -v sops >/dev/null; then
  echo "缺 sops 二进制（/usr/local/bin/sops，v3.13.3）" >&2
  exit 1
fi

# exec-env 单串命令形（判例 #1469）；--project-directory 钉根目录
# （compose v5 缺省按 -f 文件目录解析相对路径——gost.yml/schema 挂载
# 漂到 deploy/deploy/、deploy/etc/ 判例）；$$ 透传所有参数
exec sops exec-env deploy/secrets.enc.env "exec docker compose -f deploy/compose.pi.yaml --project-directory . $*"
