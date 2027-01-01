---
type: ApiSurface
name: search
path: /search/*
consumer: "program / ai-agent"
protocol: "Quickwit REST（银层行级检索主力）"
EXPOSES: ["[[Worker/worker-pipe]]"]
---
统一 API 面 search 道(owner 裁定:quickwit 的 api 也收归 caddy 代理纳管)。
quickwit REST /api/v1/{index}/search|ingest 经网关 /search 前缀——
QUICKWIT_URL 须带 /search 前缀(网关 /api/v1 前缀撞判例)。
索引源=silver Delta 表同步(silver_sync 表媒边),非 topic 消费。
