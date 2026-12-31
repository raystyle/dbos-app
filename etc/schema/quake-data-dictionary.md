# quake 资产数据字典

> 评审收根 `quake-data-model-review`（2026-12-31, status=decided）修正模型落地。
> 原子行模式（owner 裁定）：唯一key + 时间戳 + raw_json + 顶层核心列。

## 表

### quake-service（service 面）

| 列 | 型 | 语义 |
|---|---|---|
| doc_id | string | **唯一资产键** `ip_port_transport`（与战役宽表同粒度）；兼作 Kafka key |
| ip / port / transport | string/long/string | 服务三元组 |
| service_name | string | quake 服务识别名 |
| hostname | string | 主机名（多值逗号 join；缺 = ""） |
| country | string | 国家（中文；缺 = ""） |
| time | timestamp-µs | **quake 观测时间**（epoch µs；解析失败 = 0） |
| raw_json | string | quake 文档完整原文（单一事实源；Basin SQL `json_get` 可探 ≤16MiB） |
| query / job_id / workflow_id | string | 血缘（哪次查询/任务/工作流拉的） |

### quake-host（host 面）

同模式，键 = `ip`；核心列：hostname/org/asn/country/province/city/time + raw_json + 血缘。

## 语义口径（读前必读）

### latest 去重（D3 判例：湖层 append-only 零去重，物化在读层）

**资产台账/最新观测查询一律带去重窗口**（2027-01-01 服务端实证语法）：

```sql
SELECT value.doc_id, value.service_name, value.country
FROM nisshi."quake-service"
QUALIFY ROW_NUMBER() OVER (PARTITION BY value.doc_id ORDER BY value.time DESC) = 1
```

Basin SQL 语法注记：表引用须带命名空间 `nisshi.`；列是 `value.*`
struct 形（Avro value 记录投影）；`wrangler basin sql query
<account>_<bucket> "<sql>"`，token 须含 Workers R2 SQL Read 组。

- `latest=true` 拉取（缺省）：仍会有同资产多行（跨批次/重复拉取），必须按上式取最新
- `latest=false` 拉取（全历史观测）：去重键升为 `(doc_id, time)`
- 重复行的物理清理（可选）：外部引擎 DELETE + expire_snapshots

### 哨兵语义（D7 判例：nullable union 被 nisshi 拒，被迫平 schema）

| 值 | 含义 |
|---|---|
| `""`（string 列）/ `0`（数值列） | quake 未给该字段 |
| `time = 0` | 观测时间缺失/解析失败（非 1970！） |

读层归一：`NULLIF(col, '')` / `time != 0` 过滤。

### 演进（D5 判例）

已建表后**不扩列**（nisshi 湖写演进半成品——构建 update 不 commit）。新解析需求走：
1. Basin SQL `json_get(raw_json, '$.xxx')` 直探原文
2. silver 重放：raw_json 重解析落新表
3. （补丁后）PyIceberg 经 Basin Catalog ALTER 加列

### 拉取圈定

开放式 title/服务搜索会拉入噪音（8506 ARTEX vs 我方 3775 实证）——**资产盘点一律用宽表 IP 集圈定**：job `ips` 参数（body `ip_list`，查询 DSL 不收 IP 列表判例）+ `query:"*"` 通配。
