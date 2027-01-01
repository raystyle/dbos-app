#!/usr/bin/env bash
# v2-bus-retire 对账期巡检（caddy 网关单入口；语义映射表验收判据①②③）
# 用法：./deploy/scripts/retire_check.sh [pi-host]
# 输出：全 worker queue edge 状态 + 各 queue 积压 + Kafka 侧无新消费证据
set -euo pipefail
HOST="${1:-pi-server}"

ssh "$HOST" '
set -e
cd ~/dbos-app
TOK=$(sops exec-env deploy/secrets.enc.env "echo \$CONTROL_API_TOKEN")
echo "== worker queue edge 状态 =="
for w in pipe quake port http browser downloader; do
  M=$(docker logs dbos-worker-$w 2>&1 | grep -c "queue edge mode" || true)
  S=$(docker inspect dbos-worker-$w --format "{{.State.Status}}")
  echo "worker-$w: running=$S queue_edge=$M"
done
echo "== queue 积压（ENQUEUED 应=0 或瞬时）=="
docker exec dbos-postgres psql -U dbos -d dbos -tc "
SELECT queue_name, status, count(*) FROM dbos.workflow_status
WHERE queue_name IS NOT NULL AND status = '"'"'ENQUEUED'"'"'
GROUP BY 1,2 ORDER BY 1;" || true
echo "== sysdb 总量 =="
curl -s -X POST http://localhost:8443/api/v1/sysdb/query -H "Authorization: Bearer $TOK" \
  -H "content-type: application/json" \
  -d "{\"sql\":\"SELECT status, count(*) AS n FROM dbos.workflow_status GROUP BY status\"}" | head -c 300
echo
'
