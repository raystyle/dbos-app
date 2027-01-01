---
type: ApiSurface
name: mcp-ontology
path: /mcp/ontology
consumer: ai-agent
protocol: "relate MCP"
EXPOSES: ["[[Worker/worker-control]]"]
---
统一 API 面本体 MCP 道(本体也封装 docker 服务,经 MCP/API/CLI 操作
——owner 裁定)。relate serve 的 MCP 面(8091)经网关 /mcp/ontology;
HTTP query v2 面(8090)经 /ontology/*。committed 模式引擎只读不写。
