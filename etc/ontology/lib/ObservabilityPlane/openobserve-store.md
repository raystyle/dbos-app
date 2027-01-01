---
type: ObservabilityPlane
name: openobserve-store
kind: telemetry-store
signal: "logs + traces + metrics"
retention: OpenObserve 数据盘(卷)
OBSERVED_THROUGH: ["[[ApiSurface/observe]]"]
---
OpenObserve 自成体系观测面(owner 裁定:遥测进本项目自己的 OpenObserve,不依赖
外部实例)。org=default;根用户 basic auth(sops 注入)。R3 三告警
(worker-error-rate/lake-write-reject/oo-heartbeat)经 /api/v2/{org}/alerts。
oo-probe busybox sidecar 共网络名空间健康探针(重启须跟容器重挂——
netns 判例 2027-01-02)。
