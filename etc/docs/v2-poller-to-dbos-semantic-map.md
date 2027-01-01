# poller → DBOS 原生面 语义映射表（v2 重构迁移基线）

> 根：`research://Requirement/dbos-native-v2-rearchitecture`（2027-01-01 收根，D 形态 DBOS-only）
> 左列 = 现行 poller 语义（`crates/worker-core/src/poller.rs`，源码逐行）；右列 = DBOS 0.7 Rust 原生件（源码级实锤，出处 `dbos-0.7.0` 本地 registry 源码）
> 等价度：✅ 等价 / 🟡 部分等价（薄适配） / 🔴 缺口（设计补偿）

| # | poller 语义（迁移前保证） | DBOS 原生件 | 迁移后目标 | 等价度 | 缺口处理 |
|---|---|---|---|---|---|
| 1 | **幂等键** `message_workflow_id = {prefix}:{topic}:{part}:{group}:{offset}`——offset 在 group 内恒定，重投/重启/批边界漂移派生同 id；DBOS `workflow_id` 复用（默认 ReturnExisting：同 id 二次提交 join 已存在行含 SUCCESS/ERROR 终态，不重跑） | `StartOptions/EnqueueOptions.workflow_id`（历史幂等的正形位）；⚠️ queue 的 `deduplication_id` 只在**活跃态**（ENQUEUED/DELAYED/SUSPENDED/PENDING）持有，终态释放——**非历史幂等**（`src/workflow.rs:477-590`、migrations/27） | id 形原样保留，从 offset 派生改为**上游批次/snapshot 派生**（`{prefix}:{source_batch}:{seq}` 类确定性形）；挂 workflow_id 而非 deduplication_id | ✅ | 无——id 纪律是垫脚石，直迁；本体图记录每条边的 id 派生规则 |
| 2 | **毒丸单条 DLQ**：parse 失败（非法 JSON/schema 拒）只处决该 record，不牵连批；原始记录 hex 留痕进 dead-letter topic | 无独立 DLQ 件；官方语义=终态即死信：ERROR（业务错/panic）与 MAX_RECOVERY_ATTEMPTS_EXCEEDED（崩溃循环）；`list_workflows(status=[...])` 即 DLQ 查询面，修因后 resume/fork | 毒丸=parse 失败照旧在**入队前**处决（control/上游 step 层校验）；进了 DBOS 的毒丸=ERROR 终态行，input 留 sysdb，control 查询面+resume/fork 替代 DLQ topic | 🟡 | E2：毒丸 payload 超大时（>1MiB）input 走湖引用（bronze dead-letter 分区）而非 sysdb；control 加 `list_workflows(status=ERROR)` 视图路由（已大半有：parse_status 支持 error） |
| 3 | **投递重试**：dispatch 失败（sysdb 不可达等基础设施错）原地 5 次 5s→80s 倍增重试，耗尽 DLQ | 入队=`enqueue_with` 写 sysdb（Postgres 持久）——sysdb 不可达时无原生重试；但 **ENQUEUED 持久**：下游死了任务堆积不丢 | 上游 step 入队失败靠 StepOptions 进程内重试（Rust 无 durable retries，已知缺口）；入队成功后持久性由 sysdb 保证 | 🟡 | E2：入队包在带 should_retry 的 step 里；durable retries 缺位靠「step 幂等+重放」吸收（进程崩溃后恢复重跑该 step） |
| 4 | **批结清 commit**：批内全部 record 派发或 DLQ 后才 `commit_sync`——中途崩溃未提交 record 重投后同 id workflow 吸收 | 无 offset/消费组概念——queue 行 ENQUEUED 即持久，claim 后 PENDING；崩溃=workflow PENDING，恢复（`recover_workflows`）续跑或 Park 超限 | 「至少一次投递+幂等消费」换成「持久入队+workflow 重放」——sysdb 即日志，**无需 commit 纪律** | ✅ | 无——这是 D 形态的本质改善：投递持久性从「两级拼装」变「单级原生」 |
| 5 | **退避重试**（step 级）：`worker_core::retry::transient()` 5 次 5s×2 倍增 5min 帽 + `TransientError` 类型层 should_retry 分类 | `StepOptions{max_attempts,interval,backoff_rate,max_interval,should_retry}`——同构！但**进程内**（attempt 不落库；Python 有 durable_retries=True，Rust 无，#issue 面已知） | StepOptions 原样保留（已在用）；跨进程崩溃的重试=workflow 恢复重放该 step | 🟡 | 已接受：进程内退避对网络抖动足够；崩溃续跑靠恢复语义；文档化「批内多写+崩溃中断」须单 step 单 commit（湖写幂等判据） |
| 6 | **消费组/顺序**：group_id 内分区顺序；KAFKA_GROUP_ID 锚定改名连续性 | `partition_concurrency=1` 同 key 串行不同 key 并发（queue `partition_key`）；无 key 行**静默卡死**（坑 dbos-partitioned-queue-unkeyed-silent-strand） | 顺序语义=按 partition_key 串行（形变：分区序→键序）；每条边必须定义 partition_key 来源（本体图管） | 🟡 | E2：入队侧强制带 key（v2-queue-edge-pilot 验收项）；改名连续性问题消失（无 group 概念） |
| 7 | **重放/回看**：offset 重置 earliest 重吃；dead-letter topic 持久留痕 | **表即日志**：bronze `incremental_append_scan(from_snapshot_id)` + watermark；Iceberg tag 保护关键批次（snapshot expiration 30 天截窗口坑） | 重放职能迁 bronze 湖（研究腿②方案）；sysdb workflow 记录本身也是可查历史 | ✅ | bronze 建制是 v2 第③步任务；snapshot expiration 须显式调高或打 tag |
| 8 | **背压**：单进程逐条消费天然限速；限流在 worker 内（quake AIMD） | queue 四并发闸（concurrency/worker_concurrency/partition_concurrency/partition_worker_concurrency）+ rate_limit + polling_interval | 背压显式化：每 worker 注册 queue 带并发闸；全局并发含旧 PENDING 的坑用 worker_concurrency 优先 | ✅ | 本体图记每队列的闸参数；quake AIMD 留 worker 内（限流器管节奏，闸管并发，互补判例不变） |
| 9 | **派发后失败可见性**：ERROR 终态靠 control `/admin/recover-workflows` 手动点名；oo 遥测面看 dispatched 日志 | `list_workflows(status/names/queue_names/executor_ids/parent)` 过滤 + `max_recovery_attempts`（默认 100，Park 为 MAX_RECOVERY_ATTEMPTS_EXCEEDED）；launch 自恢复自发自己 executor 的 PENDING | control 保留恢复协调（点名已停 executor——researcher 建议：按稳定 executor_id+本体 worker 映射触发）；DLQ 视图=`list_workflows(status=ERROR)` 路由已有 | ✅ | control 增量：queue_names 过滤进 WfQuery；`MAX_RECOVERY_ATTEMPTS_EXCEEDED` 进 parse_status（现缺） |

## 迁移验收基线（对账判据）

1. **消息级一致**：试点期同数据双路（Kafka 边 + queue 边）产出 diff=0
2. **重投等价**：重启 worker 后，未完成任务续跑无重复（workflow_id 幂等吸收）
3. **毒丸等价**：构造非法 payload，旧路 DLQ 行数 = 新路 ERROR 终态行数，内容可对上
4. **崩溃一致性**：SIGKILL 于 step 各点（入队前/入队后/湖写前/湖写后-commit 前/commit 后-checkpoint 前），断言无半批、重跑收敛

## 涟漪登记（与昨裁的衔接）

- 「DAG 边=Kafka topic」（2026-12-31）→ 改写为「DAG 边=queue 入队（本体图定义 partition_key+id 派生）」
- 「Kafka=全队总线」（2027-01-01 晨）→ 废弃（v2-bus-retire 收网）
- 「events/messages 做边 REJECTED」→ 维持（三理由仍立；D 形态边走 queue/child/表）
