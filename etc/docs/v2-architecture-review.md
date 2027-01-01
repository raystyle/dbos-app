# v2 架构与调度 review（乘本体梳理，2027-01-01）

> flow 任务 v2-architecture-review 产出。以本体词汇表（etc/ontology/）为镜照架构现状。
> 结论分级：✅ 已对齐 / 🟡 漂移（有收束计划） / 🔴 缺口（需裁定）

## 一、调度面（DbosPrimitive: queue vs poller）

| worker | 现调度 | 目标 | 级别 |
|---|---|---|---|
| worker-pipe | DBOS queue "pipe"（QUEUE_EDGE=1 已上生产） | ✅ 终态 | ✅ |
| worker-http | Kafka poller（topic http） | queue 边 | 🔴 |
| worker-port | Kafka poller（topic port） | queue 边 | 🔴 |
| worker-quake | Kafka poller（topic asset） | queue 边 | 🔴 |
| worker-browser | Kafka poller（topic web） | queue 边 | 🔴 |
| worker-downloader | Kafka poller（topic downloads） | queue 边 | 🔴 |
| worker-indexer | Kafka poller（topic pages） | 退役（Quickwit 切表同步） | 🟡 |
| worker-metrics | Kafka poller（topic metrics） | 退役（OTel 替代） | 🟡 |
| worker-cleaner | 已退役 crate 仍在 workspace | 删除 | 🟡 |

**裁定建议**：pipe 的 QUEUE_EDGE 判例已验证（launch→register_queue→serve_admin；
workflow_id 历史幂等；孤儿 ENQUEUED 清场）。其余五个数据 worker 按同一模板逐个切
（每个：enqueue 目标改 queue + worker 挂 queue 边 + 对账期双轨），属 v2-bus-retire
的执行清单。**切序建议**：quake（无下游消费者，最独立）→ port→http（同族）→
browser → downloader（链最长）。

## 二、编排边三形落地度

| 边形 | 现状 | 级别 |
|---|---|---|
| queue 边（默认） | pipe 一个（试点绿） | 🟡 1/6 数据 worker |
| child 边（域内 fan-in） | 0 | 🟡 无场景需求——层间产线用表媒即可 |
| 表媒边（schedule+watermark） | 0（schedule 全 fleet 未用） | 🔴 gold 增量产线需要 |

**裁定建议**：child 边维持零（无 fan-in 场景）；表媒边是 gold 产线
（gold-aggregate 从 bronze/silver 增量拉数）的前置——DBOS schedule + tick 幂等 id
+ watermark（Delta snapshot 水位），随 v2-gold-quickwit-index 一并做。

## 三、层间流向 vs worker 职责（Dataset: bronze/silver/gold）

- bronze：全 worker 产出 → **已闭环**（delta_lake.py 路径表+信封）✅
- silver：silver-gate.nu 质量门 → **已闭环**（pipe workflow）✅
- gold：gold-aggregate.nu 聚合 → **手动触发闭环**；增量产线（schedule）缺 🔴
- 语义漂移：worker-browser 的 node 产出走 R2 cleaned/ + pages 流（旧形），未落
  bronze/silver 层——**应补 bronze_table 门**（与 pipe 同构）🟡

## 四、control 门面完整性（Worker: worker-control = DBOS Client 门面）

- 遗留 Kafka produce 直投 4 处（scan/browse/quake/pipe 的 Kafka 分支）🟡——
  双轨期保留，收网时摘（v2-bus-retire）
- scan/results + receipts 直消费 topic 🟡——Quickwit/Delta 查询面替代后摘
- DBOS 原生面（workflows CRUD/fork/recover/enqueue）✅

## 五、死代理（v2-dead-code-purge 执行清单）

1. worker-cleaner crate 删除（workspace members + 代码）
2. worker-indexer：Quickwit 切表同步后退役
3. worker-metrics：OTel 替代后退役
4. nisshi 全栈退役（v2-bus-retire 终点）——worker-core 的 publish/consume/avro/
   poller 模块随之删除（time 版本冲突解锁，可复评 Rust deltalake）

## 六、总结裁定

1. **架构方向确认**：本体词汇表与 D 形态（全 DBOS）互为镜像，无方向性偏差。
2. **调度收束**是最大剩余面：5 个 worker 切 queue 边（pipe 模板复制），
   2 个退役——全部归 v2-bus-retire 执行清单，切序 quake→port→http→browser→downloader。
3. **表媒边**（schedule+watermark）是 gold 产线的唯一结构性缺口。
4. **worker-browser 补 bronze_table 门**是层间一致性的小缺口。
