---
type: WorkerScript
name: scan-alive-to-quake
engine: nu
contract: "TableRef{bronze/scan_results} → {rows:[{query,ips,latest}]}（行形对 worker-quake BatchInput.jobs 元素负责）"
RUNS_ON: ["[[Worker/worker-pipe]]"]
READS: ["[[Dataset/scan-results]]"]
---
DAG 第二边(fleet-backlog dag-edge-scan-quake 判例 2027-01-01):bronze
scan_results 行集(payload 原样展开,毒丸单条处决)→ 2xx/3xx 存活过滤 →
裸 IPv4 圈定 → query:"*"+ips 100/批批切 → run_pipe enqueue 门直投
quake queue(每行一个 step,workflow_id 幂等)。
