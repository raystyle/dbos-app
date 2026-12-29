---
type: File
name: examples/servers/src/elicitation_stdio.rs
repo: modelcontextprotocol/rust-sdk
---

form/URL 两模式 elicitation 示例服务

## 机制

context.peer.elicit::<T>() 配 elicit_safe!(T) 与 schemars schema；context.peer.elicit_url(message, url, id) 返回 ElicitationAction::{Accept,Decline,Cancel}；工具分 greet_user、reset_name、secure_tool_call。

## 角色

fork/rewind/delete 等破坏性操作的二次确认参考
