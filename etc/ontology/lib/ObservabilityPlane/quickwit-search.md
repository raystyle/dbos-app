---
type: ObservabilityPlane
name: quickwit-search
kind: log-analytics
signal: "行级检索(银层结构化行——silver-assets 索引)"
retention: "索引生命周期(quickwit split,R2 quickwit/ 前缀)"
OBSERVED_THROUGH: ["[[ApiSurface/search]]"]
---
v2 索引观测面(quickwit API 收归 caddy 判例):silver Delta 表→
silver_sync 表媒边增量同步(水位=Delta 版本)。
事故判例(2027-01-02 r2-gate-shell):索引 split 存储在 R2 桶
quickwit/ 前缀(容器本地卷只是 metastore)——桶白名单勿删;
恢复序=删索引重建(POST yaml)→ silver_sync --version 0 全量重灌。
