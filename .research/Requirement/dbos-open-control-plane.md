---
type: Requirement
created: 2026-12-29
name: dbos-open-control-plane
status: researching
title: 自建 DBOS 开源控制平面（CLI+MCP）选型调研
产品主线: MCP 控制持久工作流（agent/LLM 是控制面一等公民，MCP 工具设计质量=产品体验核心，CLI 是脚本化副界面）；工作流产出数据中转 R2（引用传递+幂等发布）；本地拉取或查询（控制面发 presigned URL+产物 manifest，本地工具直连 R2 下载/DuckDB/Polars 查询；控制面侧代执行查询列为远期扩展不作 MVP）；终局定义：R2=全系统消息数据流总线（Nisshi=Kafka协议面，R2=持久层）——workflow级间交接、产物沉淀、本地/server消费全经此总线；DBOS队列仅任务调度面
写路径: R2 写入单一咽喉=Nisshi：上游与 worker 产出全部经 Kafka produce→Nisshi（schema 校验门）→落 Iceberg/Delta/Parquet 表到 R2；worker 不持 aws-sdk-s3；aws-sdk-s3 仅 control 持有（presign/manifest 只读）；读侧双面保留（Kafka 消费 或 Polars scan R2）。硬约束待验证：Nisshi 单消息上限与 GB 级产物路径（流式落表 vs 分片）
拓扑: 执行面/控制面分离：worker 全在 pi-server（compose：postgres+nisshi+app+control serve，Postgres 不出边界）；本地=控制面+拉取分析面（MCP客户端/CLI/DuckDB直连R2）。裁定：本地不直连Postgres，pi-server 常驻 control 服务（Streamable HTTP MCP+admin HTTP 同端口）为唯一远程面，CLI=HTTP 瘦客户端（研究项：CLI 复用 MCP 协议作为 client）；stdio 模式仅本地 dev
控制面界面: 三界面同 core：①MCP（Streamable HTTP 常驻+stdio dev，agent 面）②标准 HTTP API（REST 资源化，web-ready：CORS/分页/WorkflowFilter 对齐）③SSE（事件流，未来 web 实时面；事件源首选 LISTEN/NOTIFY 桥接，轮询 diff 兜底）。CLI=REST 瘦客户端。Web UI 本身 MVP 仍砍
数据生产者: 写路径的上游主要是自研 DBOS worker 工作流（worker=消费者+生产者，workflow 链经 topic 级联交接数据，外部系统接入为可选次要路径）。两条总线各司其职：DBOS 队列/system db=任务调度面（触发/重试/恢复/编排），Kafka topic/R2=数据交接面（级间数据流/产物沉淀，workflow 间不直接传大数据）。topic 命名/分区约定=级间交接契约，进 manifest 设计
消息总线: Nisshi S3 引擎 = Kafka 协议面 + R2 持久层同一体：broker 无状态在 pi-server，topic/消息/offset 落 R2。双消费面：事件驱动 worker 走 Kafka API（rdkafka/rskafka 待选型），批量分析直接 Polars scan R2 Parquet/Iceberg。研究验证：S3 引擎成熟度/语义/offset 存储位置，PG 引擎为兜底对照
用户裁定: ①恢复协调进MVP（应用加admin路由）②知识库=知识地图③MCP双形态（stdio+Streamable HTTP同binary）④数据规模=大件GB级（lazy+streaming为主路径）⑤presign=要（aws-sdk-s3为主客户端，研究与Polars object_store并存形态）⑥格式=Parquet+CSV+JSON+其他全要（feature flags全覆盖）⑦MVP砍Web UI/告警/多应用认证/企业特性⑧上游写入R2的方式默认外部系统，ref schema设计留接口；⑨Nisshi进栈作数据接入组件（上游Kafka API写入→S3引擎持久化R2→DBOS workflow消费），Compose拓扑=postgres+nisshi+app+control
系统分解: 三个解耦的应用，只经边界通信（Kafka协议/R2对象/system db），无代码耦合，各自独立镜像与compose service：①nisshi（开源现成，Kafka API server 对接 R2=S3引擎）②workers（DBOS 应用群，独立 app_name，会不断新增）③control（自研，MCP+REST+SSE）。落地：单 cargo workspace（workers/+control/），nisshi 为外部依赖，未来可拆仓
读路径: 读侧通用不绑 worker，两个标准面对所有消费者（worker/未来server/本地）开放：①Polars scan R2 表 ②Nisshi 读流（Kafka API consume）；另有 control presigned URL 临时下载。R2=共享数据湖，Nisshi=流式前面，新消费者接入只需凭据+scan或consume，无专属数据访问层。影响：产物 manifest/ref 设计要面向任意读者（指向表/topic 而非应用私有 ref）
远期形态: R2 面可做 web：公开桶/自定义域静态托管产物（URL 直接分发）；未来加一个独立 server app（web 应用，基于 control 的 REST+SSE），compose 拓扑留位 future:web。均不进 MVP
部署目标: pi-server（ssh ubuntu@pi-server 免密可达）：x86_64 Xeon 8259CL 4 vCPU / 15Gi RAM 可用13Gi / Ubuntu 24.04.4 / 磁盘余179G / Docker 29.8.2 + Compose v5.6.0 已装。无ARM分支；内存分配 postgres+nisshi+app+control 四服务预算；Polars 线程=4；镜像 linux/amd64
项目形态: 多 worker 框架：DBOS 跑各类持久工作流任务，不同 worker 各自 crate（独立 app_name/app_version/部署），共享一个 system database（app_name 隔离；队列归注册应用；跨应用 enqueue 点名 app_name；控制面 nameless 读全量/写必点名）；worker-core 共享 R2 数据面约定（ref 传递/幂等发布/presign/Polars streaming）；所有 worker dbos 同版 0.7.0（schema 迁移耦合）。Compose：postgres+nisshi+worker-*+control serve
FOUND_IN:
  - target: "[[Repo/allan2/dotenvy]]"
    why: 本地开发的 .env 体验，最小依赖
  - target: "[[Repo/apache/arrow-rs-object-store]]"
    why: R2 读写并与 Polars 共享同一 ObjectStore 类型（0.14.x）
  - target: "[[Repo/awslabs/aws-sdk-rust]]"
    why: 官方 SDK 备选：依赖重、默认 checksum 与 S3 兼容问题多，且与 Polars 的 object_store 不共享类型，落选（仅需完整 AWS 特性/STS 时备选）
  - target: "[[Repo/axodotdev/cargo-dist]]"
    why: 发布工件与 npm/npx 入口自动化；若镜像/安装脚本环境受限，退回 codegraph 式 optionalDependencies + self-heal shim
  - target: "[[Repo/clap-rs/clap]]"
    why: ctl 型子命令 CLI（workflows/queues/schedules/enqueue）的事实标准
  - target: "[[Repo/cloudflare/cloudflare-docs]]"
    why: R2 接入的官方配置与示例（endpoint/region/凭据）
  - target: "[[Repo/colbymchenry/codegraph]]"
    why: npm 封装分发多平台 Rust 二进制的机制参考
  - target: "[[Repo/dbos-inc/dbos-transact-rust]]"
    why: 控制平面直连 system database 的数据模型与 Client 语义来源
  - target: "[[Repo/dtolnay/anyhow]]"
    why: CLI 边界错误上下文（main/命令层）
  - target: "[[Repo/dtolnay/thiserror]]"
    why: 库层结构化、可匹配的错误（对齐 dbos::Error 映射）
  - target: "[[Repo/google/argh]]"
    why: 轻量 derive 备选：功能与活跃度不及 clap，落选
  - target: "[[Repo/modelcontextprotocol/rust-sdk]]"
    why: MCP 双界面（stdio + Streamable HTTP）与工具宏的官方实现
  - target: "[[Repo/pacak/bpaf]]"
    why: 组合子风格备选：生态/示例/团队熟悉度不及 clap derive，落选
  - target: "[[Repo/pola-rs/polars]]"
    why: R2 上 Parquet 的列式计算面（CPU 密集）
  - target: "[[Repo/rust-cli/config-rs]]"
    why: 分层配置过度设计：clap env + dotenvy + 显式 Settings 结构已覆盖，落选
  - target: "[[Repo/softprops/envy]]"
    why: env 反序列化备选：停更 4 年以上，落选
  - target: "[[Repo/tokio-rs/tracing]]"
    why: 结构化日志（stdio 模式下必须写 stderr）
---

为 dbos-app 服务选定全部 Rust 库与知识域地图：自建取代 Conductor 的控制平面（CLI+MCP 共享 core、直连 system database、零自有存储）+ R2 数据面（aws-sdk-rust/object_store）+ Polars 计算面

## 背景

用户原话链：想开发DBOS的Docker Compose服务 → Rust+最简自托管 → Conductor付费想要免费开源替代 → 不用Conductor自建控制平面 → 开发控制平面CLI和MCP取代Conductor → 先研究需要什么rust库和知识库 → 追加：服务需要用R2中转数据（https://developers.cloudflare.com/r2/examples/aws/aws-sdk-rust/ + https://github.com/pola-rs/polars），获取的数据和产物数据都要在R2上 → 用户指定 MCP SDK：https://github.com/modelcontextprotocol/rust-sdk（rmcp）。已确认裁定：①恢复协调进MVP（应用加admin HTTP路由供控制平面触发recover_workflows）②知识库=知识地图（库清单+知识域，非RAG）③MCP双形态（同一binary：本地stdio+Compose常驻Streamable HTTP，rmcp均支持）。已核实基线：dbos 0.7.0 MIT，Client API面完整（enqueue/cancel/resume/fork/rewind/delete/list_workflows/list_workflow_steps/queue CRUD/schedule CRUD/app版本/send/get_event/read_stream等），recover_workflows不在Client面（应用侧能力）；Conductor闭源付费被否决；本机cargo 1.97.0。

## 方法

expert转述已做（consultant子代理）：单core库+双薄界面（clap CLI + rmcp MCP）、单binary双入口、控制平面与dbos crate版本锁死同版（0.7.0）、零自有存储（system database唯一事实源）。研究路线：①MCP SDK rmcp 3.x用法/双传输/宏模式（用户已锚定）②CLI框架选型（clap 4现状vs备选）③R2接入（aws-sdk-s3 vs object_store对比，R2 S3兼容坑）④Polars异步集成（spawn_blocking、Parquet读写流式R2）⑤支撑库（serde/tracing/thiserror/config管理）⑥知识域：system database DDL（dbos-transact-rust源码migration）、executor认领与恢复机制、portable enqueue、fork/rewind前置条件与LLM护栏、schema版本耦合史、MCP破坏性操作护栏设计。gh搜先例+读dbos-transact-rust源码+沉淀Repo/File/Pitfall节点。

## 构成

（结题回填）

## 裁决

（结题回填）
