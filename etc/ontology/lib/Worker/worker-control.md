---
type: Worker
name: worker-control
role: 控制面(DBOS Client 门面:submit/fork/recover/dead-letter 查询)
api_port: 8800
capabilities: [orchestrate, recover, query, mcp]
CONTROLS: ["[[Worker/worker-pipe]]", "[[Worker/worker-http]]", "[[Worker/worker-port]]", "[[Worker/worker-quake]]", "[[Worker/worker-browser]]", "[[Worker/worker-downloader]]"]
USES: ["[[DbosPrimitive/dbos-fork]]", "[[DbosPrimitive/dbos-recovery]]", "[[DbosPrimitive/dbos-dead-letter]]", "[[DbosPrimitive/dbos-system-database]]"]
---
一切原生 DBOS:客户端控制面编排 DBOS 工作流。
