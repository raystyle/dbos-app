---
type: WorkerScript
name: silver-gate
engine: nu
contract: bronze payload 行→silver 结构化行(毒丸单条处决/必填断言/血缘信封)
RUNS_ON: ["[[Worker/worker-pipe]]"]
GATES: ["[[Dataset/silver]]"]
---
silver 质量门:nu 0.101 方言;params.rows 进,params.required 断言,
好行展开+upsert _batch_id/_workflow_id 血缘。
