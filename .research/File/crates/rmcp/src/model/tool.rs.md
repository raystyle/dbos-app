---
type: File
name: crates/rmcp/src/model/tool.rs
repo: modelcontextprotocol/rust-sdk
---

Tool/ToolAnnotations 模型（read_only_hint、destructive_hint 等）

## 机制

ToolAnnotations 字段含 read_only_hint、destructive_hint、idempotent_hint、open_world_hint；源码注释强调所有属性都是 hints，客户端不应单独据此做工具使用决策。

## 角色

MCP 工具元数据标注：delete/rewind/fork 标 destructive_hint=true
