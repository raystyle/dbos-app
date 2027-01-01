---
type: WorkerScript
name: port-open-to-scan
engine: nu
contract: port-results 行集→http 扫描目标聚合(每批≤100)
RUNS_ON: ["[[Worker/worker-pipe]]"]
---
