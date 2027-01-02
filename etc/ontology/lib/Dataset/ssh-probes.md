---
type: Dataset
name: ssh-probes
layer: bronze
format: delta-parquet
namespace: "bronze"
partition: ""
BINDS: ["[[LayerContract/bronze-envelope]]"]
---
bronze/ssh_probes 表(worker-tls SSH 面产):SSH 指纹行(banner/
hassh/hassh_str/kex_algorithms)。HASSH=服务端算法列表 MD5——
同镜像部署识别判据(目标与老魏牌 195.72.188.127 同 HASSH 实证)。
