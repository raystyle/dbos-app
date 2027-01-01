---
type: ApiSurface
name: mcp-control
path: /mcp/control
consumer: ai-agent
protocol: "rmcp streamable HTTP"
EXPOSES: ["[[Worker/worker-control]]"]
---
统一 API 面 MCP 道(owner 裁定:mcp 是 ai agent 操作,api 是程序化操作)。
control 的 rmcp 面:submit_spider_job/submit_browse_job/list_workflows/
telemetry_overview 等工具。经网关 /mcp/control 反代 control:8800。
