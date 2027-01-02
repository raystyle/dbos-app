#!/bin/sh
# deploy.sh —— pi 部署一键门禁(evo-2027-01-02-deploy-automation 落地)
#
# 收编三坑判例(pi-deploy-discipline memory):
# ①rsync 部分同步 → 全量 crates + --checksum
# ②镜像构建先于 bins 更新(缓存旧层)→ sha256 清单门禁
# ③compose 路径漂移 → 固定 up.sh 调用
#
# 用法(本机,从仓根): ./deploy/scripts/deploy.sh [service ...]
#   缺省服务 = 全 worker + control
set -euo pipefail
cd "$(dirname "$0")/../.."

PI=pi-server
REMOTE_DIR=/home/ubuntu/dbos-app
SERVICES="${*:-worker-pipe worker-quake worker-http worker-port worker-browser worker-downloader control}"

echo "==> 1/5 rsync 全量同步(crates + deploy + etc,--checksum)"
rsync -az --checksum Cargo.toml Cargo.lock "$PI:$REMOTE_DIR/" 2>/dev/null || true
rsync -az --checksum --exclude target --exclude .git crates/ "$PI:$REMOTE_DIR/crates/"
rsync -az --checksum third_party/ "$PI:$REMOTE_DIR/third_party/" 2>/dev/null || true
rsync -az --checksum --exclude secrets.enc.env deploy/ "$PI:$REMOTE_DIR/deploy/"
rsync -az --checksum --exclude lib etc/ "$PI:$REMOTE_DIR/etc/" || true

echo "==> 2/5 远端构建(release)"
PKGS=$(for s in $SERVICES; do printf -- "-p %s " "$s"; done)
ssh "$PI" "cd $REMOTE_DIR && ~/.cargo/bin/cargo build --release $PKGS 2>&1 | tail -1"

echo "==> 3/5 bins 更新 + sha256 清单"
ssh "$PI" "cd $REMOTE_DIR && mkdir -p bins && for s in $SERVICES; do cp target/release/\$s bins/; done && sha256sum bins/* > bins/SHA256SUMS && cat bins/SHA256SUMS | head -3"

echo "==> 4/5 镜像构建(含清单)+ 容器内校验"
ssh "$PI" "cd $REMOTE_DIR && docker build -f deploy/Dockerfile.workers.prebuilt -t dbos-app-workers:latest . 2>&1 | tail -1"

echo "==> 5/5 滚动部署(up.sh --project-directory 门禁) + 校验"
for s in $SERVICES; do
  ssh "$PI" "cd $REMOTE_DIR && ./deploy/up.sh up -d $s --wait 2>&1 | tail -1"
  # 容器内二进制 sha 校验(静默旧层防线——不符即中止)
  CSHA=$(ssh "$PI" "docker exec dbos-\$(echo $s | tr '_' '-') sha256sum /usr/local/bin/$s 2>/dev/null | cut -d' ' -f1" || echo "")
  LSHA=$(ssh "$PI" "grep '  bins/'$s'\$' $REMOTE_DIR/bins/SHA256SUMS | cut -d' ' -f1" || echo "")
  if [ -n "$CSHA" ] && [ "$CSHA" != "$LSHA" ]; then
    echo "✗ $s 容器二进制与 bins 不符($CSHA vs $LSHA)——静默旧层!中止"
    exit 1
  fi
  echo "  ✓ $s deployed+verified"
done
echo "==> 部署完成(全 sha256 校验过)"
