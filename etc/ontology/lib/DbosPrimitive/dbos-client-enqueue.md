---
type: DbosPrimitive
name: dbos-client-enqueue
semantics: "DBOS 0.7 Client::enqueue_with：跨 app 直投 queue（nameless 全应用视图）"
durability: "sysdb 行写（ENQUEUED 状态）；workflow 上下文内调用是父的检查点——重放拿同 handle 不重复投"
---
v2 dag-edge 判例(2027-01-01):worker 进程内 PIPE_ENQUEUE(OnceLock nameless
Client)直投目标 app 的 queue——control enqueue_queue 同形(三界面同 core)。
workflow_id 幂等键;step 内调用被 InsideStep 拒绝,须在 workflow 体 step 外。
