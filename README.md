# dbos-app

DBOS 持久工作流数据服务：**MCP/REST/SSE 控制的多 worker 框架，数据流全经 R2 消息总线（Nisshi 承 Kafka 协议），本地全权拉取分析。**

## 架构（三解耦应用 + 观测）

```
pi-server (AWS VPS, x86_64/15Gi)              本地
┌──────────────────────────────────┐         ┌──────────────────────┐
│ postgres   system db + 元数据     │         │ MCP 客户端（agent）    │
│ nisshi     Kafka API ↔ R2 湖写    │  HTTP/  │ CLI（REST 瘦客户端）   │
│ quickwit   搜索（自编译 jieba 版） │  SSE/   │ DuckDB/Polars 直连 R2 │
│ worker-*   DBOS 持久工作流群      │  MCP    └──────────────────────┘
│ control    三界面控制面            │ ◄─────►        ▲
│ openobserve+otelcol  观测         │                │ presign/manifest
└──────────────────┬───────────────┘                │
                   ▼                                ▼
             Cloudflare R2（输入+产物，GB 级 Parquet/CSV/JSON 湖表）
```

- **写路径单一咽喉**：上游与 worker 产出全经 Kafka produce → Nisshi（schema 校验）→ Parquet 落 R2
- **读路径开放两面**：Polars 云扫描 / Kafka consume，worker/server/本地同一种读法
- **两总线分工**：DBOS 队列管任务调度（触发/重试/恢复），Kafka topic 管数据交接
- **引用传递**：workflow input/output 只存引用，GB 级 blob 永不进 system database

## Workspace

| crate | 职责 |
|---|---|
| `crates/worker-core` | 共享数据面：R2 客户端（object_store 0.14.3 统一，Signer presign）、ArtifactRef 引用契约、Polars 云扫描、spawn_blocking 计算隔离 |
| `crates/worker-quickstats` | 冒烟工具：R2×Polars 主路径验证 |
| `crates/worker-metrics` | 首个 worker：Kafka poller → DBOS 聚合 workflow → 产出 summary topic（含 admin 恢复路由） |

## 快速开始（本地开发栈）

```bash
cp .env.example .env   # 填 R2_ACCOUNT_ID / R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY
docker compose -f compose.dev.yaml up -d --wait    # postgres + nisshi(PG引擎+parquet湖写R2)

# 冒烟：写测试 parquet 到 R2 并云扫描
cargo run -q -p worker-quickstats -- --fixture && cargo run -q -p worker-quickstats

# 建测试 topic 并投记录（nisshi CLI 在容器内）
docker exec dbos-dev-nisshi /nisshi topic create metrics --broker tcp://127.0.0.1:9092
echo '{"key":"ada","value":{"ts":1735460000000,"user":"ada","event":"login","score":95}}' \
  | docker exec -i dbos-dev-nisshi /nisshi cat produce metrics --broker tcp://127.0.0.1:9092

# 起 worker（poller 消费 → DBOS workflow 聚合 → 产 metrics-summary 落 R2）
DBOS_SYSTEM_DATABASE_URL=postgresql://dbos:dbos@localhost:5432/dbos \
DBOS__VMID=worker-metrics-dev \
KAFKA_BOOTSTRAP=127.0.0.1:9092 KAFKA_BROKER_URL=tcp://127.0.0.1:9092 \
cargo run -q -p worker-metrics

# 验证产物
cargo run -q -p worker-quickstats -- --prefix metrics-summary
```

## 关键选型（研究档案见 `.research/`，根节点 `dbos-open-control-plane`）

dbos =0.7.0（MIT，全 worker+control 锁死同版）· object_store =0.14.3（统一 R2 客户端+presign）·
polars =0.55.2（lazy/streaming 云扫描）· nisshi 0.9.2 容器（PG 引擎+湖写；client 走 git rev）·
rmcp 3.17.1（MCP）· clap 4.6 · quickwit 0.9.3 自编译（树内 jieba 中文分词）·
openobserve v1.3.0（AGPL，独立容器不传染）+ otelcol-contrib 采集

## License

MIT
