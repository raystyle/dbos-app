---
type: ApiSurface
name: search
path: /search/*
consumer: "program / ai-agent"
protocol: "Quickwit REST（bronze/silver 行级检索面）"
EXPOSES: ["[[Worker/worker-pipe]]"]
---
统一 API 面 search 道(owner 裁定:quickwit 的 api 也收归 caddy 代理纳管)。
quickwit REST /api/v1/{index}/search|ingest 经网关 /search 前缀——
QUICKWIT_URL 须带 /search 前缀(网关 /api/v1 前缀撞判例)。

索引族(evo 2027-01-02 多表检索面落地):
- silver-assets(silver Delta 表同步,水位真增量——silver_sync 水位
  持久化后 already_latest 跳过,重复文档堆积根除)
- quake-service(bronze/quake_service 灌入,ip 检索 196 hits——
  payload 展开 ip/port/service_name 升顶层)
- bronze-scan_results(bronze_ingest.py 通用灌入,payload:ARTEX
  202 hits)
- 模板族 template-bronze(bronze-* glob 路由,ingest v2 对不存在
  索引自动建——新表零手工;struct 判例 template_id/index_root_uri/
  doc_mapping 顶层)

quickwit 判例:port u64 拒字符串(ingest 侧归 int);ip 检索用
text+raw 非 ip 型;改 mapping 须删索引重建(#5738);大批 publish
延迟 40s;default_search_fields 决定无字段查询面。
