//! 遥测面（v2-otel-observability：全 worker OTLP 直推 OpenObserve）。
//!
//! owner 裁定（2027-01-01）：观测不该是 Kafka topic→worker 聚合管道，
//! 是 OTel——tracing/metrics/logs 经 OTLP 直推栈内 OpenObserve
//! （nisshi 判例：OTLP 直连，推优先；Vector 只留容器日志拉面兜底）。
//!
//! 双写：stdout（docker logs）+ OTLP（OO 查询面）。
//! workflow 对齐：span 带 workflow_id 属性（sysdb 行↔遥测面互查——
//! ERROR 定位到 step 的查询键）。
//!
//! logs 面（owner 收账 2027-01-02「能不能分好日志 org」）：tracing 事件
//! 经 OTLP LogExporter 直推 OO logs stream——bug/异常分析的主力信号
//! （traces 只有 span 骨架，错误细节在事件日志里）。org 分流：
//! OTEL_EXPORTER_OTLP_ENDPOINT 的 org 段由 compose 注入（workers
//! 独立 org，与 default 探活面分开）。
//!
//! 环境变量（compose 注入，缺省=不推只 stdout）：
//! - OTEL_EXPORTER_OTLP_ENDPOINT：OO 端点（http://openobserve:5080/api/<org>）
//! - OTEL_EXPORTER_OTLP_HEADERS：Authorization=Basic ...（OO basic auth）
//! - OTEL_SERVICE_NAME：服务名（各 worker 自带 app_name）

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_otlp::WithHttpConfig;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// 共享：headers 解析（OTEL_EXPORTER_OTLP_HEADERS=K1=V1,K2=V2）
fn parse_otlp_headers() -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    if let Ok(h) = std::env::var("OTEL_EXPORTER_OTLP_HEADERS") {
        for pair in h.split(',') {
            if let Some((k, v)) = pair.split_once('=') {
                map.insert(k.trim().to_owned(), v.trim().to_owned());
            }
        }
    }
    map
}

/// 初始化 tracing：stdout + OTLP traces(span) + OTLP logs(事件——bug
/// 分析主力)。endpoint 未设时只 stdout（dev 形）。
/// 返回 (tracer_provider, logger_provider)——进程生命周期持有。
pub fn init_telemetry(
    service_name: &str,
) -> Option<(
    opentelemetry_sdk::trace::SdkTracerProvider,
    opentelemetry_sdk::logs::SdkLoggerProvider,
)> {
    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()?;
    let endpoint = endpoint.trim_end_matches('/');
    // OO 判例：OTLP 端点是 HTTP/protobuf 形（5080/api/<org>——
    // 非独立 gRPC 端口），tonic gRPC 打 HTTP 端口报 Internal；
    // 0.33.1 判例：程序化 with_endpoint 不拼 signal path——须带
    // 全路径（/v1/traces、/v1/logs）
    let headers = parse_otlp_headers();
    let resource = opentelemetry_sdk::Resource::builder()
        .with_service_name(service_name.to_owned())
        .build();

    // traces：span 导出
    let traces_endpoint = format!("{endpoint}/v1/traces");
    let mut span_builder = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
        .with_endpoint(&traces_endpoint);
    if !headers.is_empty() {
        span_builder = span_builder.with_headers(headers.clone());
    }
    let span_exporter = span_builder.build().ok()?;
    let tracer_provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(span_exporter)
        .with_resource(resource.clone())
        .build();

    // logs：事件日志导出（owner 收账：q3005 风暴类 bug 在事件日志里，
    // traces span 骨架不足以支撑异常分析）
    let logs_endpoint = format!("{endpoint}/v1/logs");
    let mut log_builder = opentelemetry_otlp::LogExporter::builder()
        .with_http()
        .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
        .with_endpoint(&logs_endpoint);
    if !headers.is_empty() {
        log_builder = log_builder.with_headers(headers);
    }
    let logger_provider = match log_builder.build() {
        Ok(exporter) => opentelemetry_sdk::logs::SdkLoggerProvider::builder()
            .with_batch_exporter(exporter)
            .with_resource(resource)
            .build(),
        // logs exporter 失败不废 traces——traces 照推
        Err(e) => {
            eprintln!("OTLP logs exporter 构建失败（只推 traces）: {e}");
            return Some((tracer_provider, noop_logger_provider()));
        }
    };

    let tracer = tracer_provider.tracer(service_name.to_owned());
    let opentelemetry_layer = tracing_opentelemetry::layer().with_tracer(tracer);
    let logs_layer =
        opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(&logger_provider);

    let filter = tracing_subscriber::EnvFilter::new(
        std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()),
    );
    tracing_subscriber::registry()
        .with(filter)
        .with(opentelemetry_layer)
        .with(logs_layer)
        .with(tracing_subscriber::fmt::layer())
        .init();
    Some((tracer_provider, logger_provider))
}

/// logs 失败兜底：noop provider（持形不废调用方）
fn noop_logger_provider() -> opentelemetry_sdk::logs::SdkLoggerProvider {
    opentelemetry_sdk::logs::SdkLoggerProvider::builder().build()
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
    static PROVIDERS: std::sync::OnceLock<
        Option<(
            opentelemetry_sdk::trace::SdkTracerProvider,
            opentelemetry_sdk::logs::SdkLoggerProvider,
        )>,
    > = std::sync::OnceLock::new();
    if std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok() {
        let p = init_telemetry(service_name);
        let _ = PROVIDERS.set(p);
    } else {
        init_stdout_only();
    }
}
