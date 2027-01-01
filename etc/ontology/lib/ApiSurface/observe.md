---
type: ApiSurface
name: observe
path: /observe/*
consumer: human
protocol: "OpenObserve Web/REST"
EXPOSES: ["[[Worker/worker-control]]"]
---
统一 API 面 observe 道(owner 裁定:遥测查询也应该是统一的代理入口,由
caddy 统一管理)。OpenObserve 5080 经网关 /observe 前缀——OpenObserve 面板、
_search 查询(_search 的 start_time 是微秒判例)、R3 告警经
/api/v2/{org}/alerts(v2-worker-error-rate/lake-write-reject/oo-heartbeat)。
