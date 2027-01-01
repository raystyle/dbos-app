---
type: ApiSurface
name: ui-browser
path: /ui/browser/*
consumer: human
protocol: "HTTP + WebSocket（Chrome 会话镜像）"
EXPOSES: ["[[Worker/worker-browser]]"]
---
统一 API 面 UI 道(owner 裁定:UI 是人类操作,登陆保持 Chrome 的会话状态,
worker 的 profile 持久)。browse worker 四接口之一:UI=人看操作。
screencast 镜像 + Input.dispatch 输入回传 + controller lease 争用闸
(selkies 语义)。经网关 /ui/browser 反代 worker-browser:3005。
