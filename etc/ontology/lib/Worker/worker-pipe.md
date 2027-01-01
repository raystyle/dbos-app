---
type: Worker
name: worker-pipe
role: 数据管道(nu 白名单脚本清洗/聚合,原 worker-shell 更名 2027-01-01)
admin_port: 3009
vmid: pi-worker-pipe-1
queue: pipe
capabilities: [silver-gate, bronze-direct-write, html-to-text, rows-identity, table-ref-input, enqueue-downstream]
PRODUCES: ["[[Dataset/bronze]]"]
READS: ["[[Dataset/bronze]]", "[[Dataset/silver]]", "[[Dataset/gold]]"]
ORCHESTRATES: ["[[Worker/worker-quake]]"]
CONTROLS: ["[[Worker/worker-pipe]]"]
EMITS_TO: ["[[ObservabilityPlane/otel-otlp]]", "[[ObservabilityPlane/sysdb-receipts]]"]
USES: ["[[DbosPrimitive/dbos-queue]]", "[[DbosPrimitive/dbos-workflow]]", "[[DbosPrimitive/dbos-step]]", "[[DbosPrimitive/dbos-client-enqueue]]"]
---
编排边:DBOS queue "pipe"(worker_concurrency=2,partition_key=script);api 前缀 /api/v1/pipe/*;
workflow run_pipe 三段 step(fetch→exec nu→publish:bronze 湖链/流/R2)。

v2 dag-edge 扩面(2027-01-01):InputSpec 四形(inline/r2_refs/topic_ref 退役
/table_ref——Delta 表媒边输入);enqueue 下游门(EnqueueSpec:脚本产出行逐行
enqueue 目标 app queue,每行一个 step,PIPE_ENQUEUE nameless Client);
ORCHESTRATES pipe→quake 第二边(scan-alive-to-quake 判例)。
