---
type: Worker
name: worker-pipe
role: 数据管道(nu 白名单脚本清洗/聚合,原 worker-shell 更名 2027-01-01)
admin_port: 3009
vmid: pi-worker-pipe-1
queue: pipe
capabilities: [silver-gate, bronze-direct-write, html-to-text, rows-identity]
PRODUCES: ["[[Dataset/bronze]]"]
READS: ["[[Dataset/bronze]]", "[[Dataset/silver]]", "[[Dataset/gold]]"]
CONTROLS: ["[[Worker/worker-pipe]]"]
USES: ["[[DbosPrimitive/dbos-queue]]", "[[DbosPrimitive/dbos-workflow]]", "[[DbosPrimitive/dbos-step]]"]
---
编排边:DBOS queue "pipe"(worker_concurrency=2,partition_key=script);api 前缀 /api/v1/pipe/*;
workflow run_pipe 三段 step(fetch→exec nu→publish:bronze 湖链/流/R2)。
