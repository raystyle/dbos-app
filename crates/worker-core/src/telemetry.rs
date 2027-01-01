//! 遥测面（v2-otel-observability：全 worker OTLP 直推 OpenObserve）。
//!
//! owner 裁定（2027-01-01）：观测不该是 Kafka topic→worker 聚合管道，
//! 是 OTel——tracing/metrics/logs 经 OTLP 直推栈内 OpenObserve
//! （nisshi 判例：OTLP 直连，推优先；Vector 只留容器日志拉面兜底）。
//!
//! 双写：stdout（docker logs/Vector 拉）+ OTLP（OO 查询面）。
//! workflow 对齐：span 带 workflow_id 属性（sysdb 行↔遥测面互查——
//! ERROR 定位到 step 的查询键）。
//!
//! 环境变量（compose 注入，缺省=不推只 stdout）：
//! - OTEL_EXPORTER_OTLP_ENDPOINT：OO 端点（http://openobserve:5080/api/default）
//! - OTEL_EXPORTER_OTLP_HEADERS：Authorization=Basic ...（OO basic auth）
//! - OTEL_SERVICE_NAME：服务名（各 worker 自带 app_name）

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_otlp::WithHttpConfig;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// 初始化 tracing：stdout + OTLP（endpoint 未设时只 stdout——dev 形）。
/// 返回 guard（进程生命周期持有——drop 即断 OTLP）。
pub fn init_telemetry(service_name: &str) -> Option<opentelemetry_sdk::trace::SdkTracerProvider> {
    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()?;
    // OO 判例：OTLP 端点是 HTTP/protobuf 形（5080/api/default——
    // 非独立 gRPC 端口），tonic gRPC 打 HTTP 端口报 Internal；
    // Authorization 头经 OTEL_EXPORTER_OTLP_HEADERS 注入
    // （Authorization=Basic ... 形——OO basic auth）
    // 0.33.1 判例：程序化 with_endpoint 不拼 signal path（直接 parse）——
    // endpoint 须带全路径 /v1/traces；不传则 env 路径自动拼。
    // 我们的 env OTEL_EXPORTER_OTLP_ENDPOINT=http://oo:5080/api/default
    // 是 OO 前缀形（无 signal path），故程序化拼全路径
    let traces_endpoint = format!("{}/v1/traces", endpoint.trim_end_matches('/'));
    let mut builder = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
        .with_endpoint(&traces_endpoint);
    // OO basic auth：OTEL_EXPORTER_OTLP_HEADERS（Authorization=Basic ..）
    // 经 WithHttpConfig::with_headers 注入（0.33.1 判例：env 不自动读）
    if let Ok(h) = std::env::var("OTEL_EXPORTER_OTLP_HEADERS") {
        let mut map = std::collections::HashMap::new();
        for pair in h.split(',') {
            if let Some((k, v)) = pair.split_once('=') {
                map.insert(k.trim().to_owned(), v.trim().to_owned());
            }
        }
        builder = builder.with_headers(map);
    }
    let exporter = builder.build().ok()?;

    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(service_name.to_owned())
                .build(),
        )
        .build();

    let tracer = provider.tracer(service_name.to_owned());
    let opentelemetry_layer = tracing_opentelemetry::layer().with_tracer(tracer);

    let filter = tracing_subscriber::EnvFilter::new(
        std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()),
    );
    tracing_subscriber::registry()
        .with(filter)
        .with(opentelemetry_layer)
        .with(tracing_subscriber::fmt::layer())
        .init();
    Some(provider)
}

/// stdout-only 形（OTLP 未配置的 dev 兜底）。
pub fn init_stdout_only() {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();
}

/// 统一入口：main 调这个（OTLP 配了推，没配 stdout）。
/// Provider 持在全局 OnceLock——进程生命周期不 drop（OTLP 批量
/// 导出器靠进程退出前 flush）。
pub fn init(service_name: &str) {
    dotenvy::dotenv().ok();
    static PROVIDER: std::sync::OnceLock<Option<opentelemetry_sdk::trace::SdkTracerProvider>> =
        std::sync::OnceLock::new();
    if std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok() {
        let p = init_telemetry(service_name);
        let _ = PROVIDER.set(p);
    } else {
        init_stdout_only();
    }
}
