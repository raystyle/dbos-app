---
type: ApiSurface
name: api-v1
path: /api/v1/*
consumer: program
protocol: "HTTP REST（DBOS Client API 门面 + sysdb psql 只读面）"
EXPOSES: ["[[Worker/worker-control]]"]
---
统一 API 面(owner 裁定 2027-01-01:所有接口统一 MCP/API/CLI,收口 caddy;
面向总的 DBOS Client API 调度+面向 DBOS 的 psql)。
子面:pipe/jobs(nu 任务)、quake/jobs、scan(submit/rerun)、workflows
(查进度)、sysdb/query(SELECT-only psql)、events(SSE)。
CLI 消费(px)与程序化消费共用本面——三界面同 core 判例。
