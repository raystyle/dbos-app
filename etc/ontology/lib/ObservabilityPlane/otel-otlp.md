---
type: ObservabilityPlane
name: otel-otlp
kind: telemetry-pipeline
signal: "traces（workflow_id 进 span——sysdb 行 ↔ 遥测面互查键）"
retention: OO 管理
EMITS_TO: []
OBSERVED_THROUGH: ["[[ApiSurface/observe]]"]
---
观测面上报道(v2-otel-observability):全 worker worker-core telemetry.rs
opentelemetry-otlp 0.33.1 http/protobuf exporter 直推 OO(推优先判例)。
判例:程序化 with_endpoint 须全路径 /v1/traces;OTEL_EXPORTER_OTLP_HEADERS
不自动读须 WithHttpConfig::with_headers。
