---
type: ObservabilityPlane
name: otel-otlp
kind: telemetry-pipeline
signal: "traces（span 骨架）+ logs（事件日志——bug/异常分析主力）"
retention: OpenObserve 管理
EMITS_TO: []
OBSERVED_THROUGH: ["[[ApiSurface/observe]]"]
---
观测面上报道(v2-otel-observability + 2027-01-02 owner 收账扩面):
全 worker worker-core telemetry.rs opentelemetry-otlp 0.33.1
http/protobuf exporter 直推 OpenObserve(推优先判例)。

观测本体对齐(owner 裁定 2027-01-02「观测名 部署名 org 要统一」):
- service_name = APP_NAME = compose 服务名(六 worker: worker-pipe/
  worker-quake/worker-port/worker-http/worker-browser/worker-downloader
  + control)——三层同词,遥测分析按名即达部署
- OpenObserve org=workers(独立 org,与 default 探活面分流——owner「分好日志
  org」裁定)
- logs 面:tracing 事件经 opentelemetry-appender-tracing
  OpenTelemetryTracingBridge 直推(/v1/logs)——q3005 类限流风暴
  在事件日志里,traces span 骨架不足以支撑异常分析(判例:退避
  风暴发现不了的四层断链之一)

判例:程序化 with_endpoint 须全路径(/v1/traces、/v1/logs);
OTEL_EXPORTER_OTLP_HEADERS 不自动读须 with_headers。
分析面:deploy/scripts/oo_analyze.py(health/errors/worker/q3005/slow
——OpenObserve 1.3 _search 判例:URL 参数 type= 非 stream_type=;logs stream
名 "logs"、traces stream 名 "default")。
