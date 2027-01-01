---
type: Dataset
name: bronze
layer: bronze
format: iceberg-parquet
namespace: bronze
partition: ingest_date(day)
BINDS: ["[[LayerContract/bronze-envelope]]"]
FLOWS_TO: ["[[Dataset/silver]]"]
---
铜层=worker 与工作流产出的原生数据(owner 裁定 2027-01-01):只加信封不重算。
payload 列 JSON 字符串原样(bronze 契约)。
