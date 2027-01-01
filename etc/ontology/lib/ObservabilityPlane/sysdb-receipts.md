---
type: ObservabilityPlane
name: sysdb-receipts
kind: workflow-audit
signal: "workflow output/error/status（回执与死信终态行）"
retention: "sysdb postgres（pgdata 卷）"
OBSERVED_THROUGH: ["[[ApiSurface/api-v1]]"]
---
v2 收网观测面:回执经 DBOS workflow output——sysdb 直查
(workflow_status 行,GET /api/v1/workflows/{id} 或 sysdb psql 面)。
死信=终态行,查询面走 control list_workflows(status)。
编排观测(队列积压/重试)与业务回执同源——一切原生 DBOS。
