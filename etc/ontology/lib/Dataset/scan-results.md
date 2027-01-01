---
type: Dataset
name: scan-results
layer: bronze
format: delta-parquet
namespace: "bronze"
partition: ""
PRODUCES_FROM: []
BINDS: ["[[LayerContract/bronze-envelope]]"]
FLOWS_TO: ["[[Dataset/quake-assets]]"]
READS_BY: ["[[WorkerScript/scan-alive-to-quake]]"]
---
bronze/scan_results 表(worker-http scan_targets 产):http 探测行集
(url/status/title/rt_ms/techs),bronze 原样 payload 契约。Delta 路径表
s3://dbos-app-data/bronze/scan_results。

表媒边消费面(TableRef):scan-alive-to-quake.nu 读存活行圈定 quake 任务
(dag-edge 第二边);gold-aggregate/silver-gate 同族消费形。
