---
type: Dataset
name: quake-assets
layer: bronze
format: delta-parquet
namespace: "bronze"
partition: ""
BINDS: ["[[LayerContract/bronze-envelope]]"]
READS_BY: ["[[Worker/worker-quake]]"]
---
bronze/quake_service + quake_host 表(worker-quake fetch_quake 产):
Quake 检索行集(service 面与 host 面)。Delta 路径表
s3://dbos-app-data/bronze/quake_service、s3://dbos-app-data/bronze/quake_host。

dag-edge 第二边的终点:scan 存活 IP 经 scan-alive-to-quake.nu 圈定 →
quake queue → fetch_quake 拉富化行入此表族。
