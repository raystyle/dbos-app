---
type: Dataset
name: tls-probes
layer: bronze
format: delta-parquet
namespace: "bronze"
partition: ""
BINDS: ["[[LayerContract/bronze-envelope]]"]
---
bronze/tls_probes 表(worker-tls 产):TLS 指纹行(ja3/ja4/ja4s/alpn/
cert_subject/tls_version/cipher)。bronze 原样 payload 契约。
