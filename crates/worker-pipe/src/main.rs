//! worker-pipe：数据管道 worker（原 worker-shell 更名，owner 裁定
//! 2027-01-01：shell 承担的是 pipe 的业务——数据在层间流动的清洗/聚合
//! 管道，不是 shell 命令的语义）。
//!
//! 链路：queue 边（QUEUE_EDGE=1：DBOS 原生 queue "pipe"）或 topic `nu`
//! （双轨对账期；workflow id 形 pipe:nu:0:N）→ step 三段
//! （fetch 输入 → exec nu → publish 结果：bronze 直写湖链 / 流 / R2）
//! → 回执 `nu-done`。
//!
//! 契约判例（DAG 流式编排研究收根 + cleaner 实战沉淀）：
//! - **脚本白名单**：只认 `NU_SCRIPT_DIR`（缺省 /scripts/nu，git 管控）
//!   下的文件名；默认拒 inline 脚本体（判例：脚本即代码，代码走 git
//!   评审，任务面不带代码）
//! - **hash 血缘**：script sha256 入回执——任何一次重放可对上脚本版本
//! - **三形输入**：inline（小数据直接带）/ r2_refs（大对象引用下载）
//! - **大对象引用**：结果批 > 阈值（缺省 900KB，Kafka 1MiB 帽余量）
//!   → 整批落 R2 + 发单条引用行（r2_key/sha256/rows）——数据不进流
//! - **空批不发**（Nisshi 毒丸判例）
//! - 脚本签名：`nu <script> <job_path>`，job JSON
//!   落盘传入；stdout 须是 JSON：{rows: [...]}（rows 缺省可裸数组/对象）

use dbos::DBOS;
use std::sync::OnceLock;

/// 下游 enqueue 的 DBOS Client（nameless——进程内直投目标 app 的 queue）。
/// OnceLock 惰性建：首个 enqueue 门任务触发连接。
static PIPE_ENQUEUE: OnceLock<dbos::Client> = OnceLock::new();
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

mod nu_embed;

use worker_core::config::R2Config;
use worker_core::r2::{build_store, sha256_hex};

const APP_NAME: &str = "worker-pipe";
/// nu 子进程超时秒
const NU_TIMEOUT_SECS: u64 = 300;

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum PipeError {
    #[error("shell: {0}")]
    Shell(String),
    #[error("upload: {0}")]
    Upload(String),
    #[error("kafka: {0}")]
    Kafka(String),
    #[error("io: {0}")]
    Io(String),
}

impl worker_core::retry::TransientError for PipeError {
    /// 类型层瞬态分类：Shell=脚本执行错（确定性——脚本 bug/数据形错；
    /// 含 nu 300s 超时：重试同结果，5 次退避占住分区 25min，判永久）
    /// 委托上游重投语义处理；Upload/Kafka 网络面走共享分类器；
    /// Io=本地文件错判永久
    fn is_transient(&self) -> bool {
        match self {
            PipeError::Shell(_) | PipeError::Io(_) => false,
            PipeError::Upload(m) | PipeError::Kafka(m) => {
                worker_core::retry::is_transient_msg(m)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// envelope
// ---------------------------------------------------------------------------

/// 任务信封（queue `pipe` 的记录）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PipeJob {
    /// 白名单脚本文件名（NU_SCRIPT_DIR 下；拒路径分隔符 = 拒穿越）
    script: String,
    /// 输入面
    input: InputSpec,
    /// 透传给脚本的参数（原样进 job JSON 的 params）
    #[serde(default)]
    params: Option<serde_json::Value>,
    /// 结果产出 topic（缺省不发结果流，只回执）
    #[serde(default)]
    output: Option<String>,
    /// bronze 直写目标表（v2 第③步：行集信封化入 bronze namespace
    /// Iceberg 表；与 output topic 互斥优先——bronze 时代替换流边）
    #[serde(default)]
    bronze_table: Option<String>,
    /// silver 落湖目标表（v2 第④步：质量门后的好行入 silver namespace；
    /// rejected 行不落层，进回执计数）
    #[serde(default)]
    silver_table: Option<String>,
    /// gold 落湖目标表（v2 第④步：聚合行入 gold 层——gold-aggregate 产出）
    #[serde(default)]
    gold_table: Option<String>,
    /// bronze 信封 source 列（数据源名，如 http/quake/browse）
    #[serde(default)]
    bronze_source: Option<String>,
    /// 下游 queue 边（dag-edge-scan-quake 判例 2027-01-01）：脚本产出行 =
    /// 下游任务行，逐行 enqueue 到目标 DBOS queue（pipe→quake 第二边；
    /// 行形由脚本契约对下游 BatchInput.jobs 元素负责）
    #[serde(default)]
    enqueue: Option<EnqueueSpec>,
}

/// 下游 enqueue 目标（跨 app queue 边）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct EnqueueSpec {
    /// 目标 queue 名（如 quake）
    queue: String,
    /// 目标 app 名（如 worker-quake）
    app: String,
    /// 目标 workflow 名（如 fetch_quake）
    workflow: String,
    /// 分区键（缺省 = queue 名）
    #[serde(default)]
    partition_key: Option<String>,
}

/// 四形输入（契约：inline 小数据 / r2_refs 大对象引用 / topic_ref 流式边——
/// DAG 边定义形：上游 topic 的行集直接进脚本）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum InputSpec {
    /// 内联单文档（任意 JSON）
    Inline { value: serde_json::Value },
    /// R2 对象引用列表（逐个下载为本地文件给脚本）
    R2Refs { keys: Vec<String> },
    /// 上游 topic 引用（DAG 边定义）：fetch 该 topic 行集（Avro OCF 解码）
    /// 为单个 JSON 数组文件给脚本
    TopicRef {
        topic: String,
        /// 起始 offset（缺省 0 = 全量尾部窗口）
        #[serde(default)]
        offset: Option<i64>,
        /// 单批最大记录数（缺省 500）
        #[serde(default)]
        limit: Option<i32>,
    },
    /// Delta 湖表引用（v2 表媒边——dag-edge-scan-quake 判例）：读
    /// layer/table 行集为单个 JSON 数组文件给脚本
    TableRef {
        /// 层/表（如 bronze/scan_results）
        table: String,
        /// 只读该 Delta 版本之后的提交（水位增量；缺省全量）
        #[serde(default)]
        since_version: Option<i64>,
        /// 行数帽
        #[serde(default)]
        limit: Option<u64>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    jobs: Vec<PipeJob>,
}

/// 回执（queue pipe workflow output JSON）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PipeReceipt {
    job_id: String,
    script: String,
    /// 脚本 sha256（血缘——重放可对上版本）
    script_sha256: String,
    /// 结果行数（inline 直入流的行数）
    rows: usize,
    /// 输入形：inline | r2_refs | table_ref
    input_kind: String,
    /// 结果走 R2 引用时的对象键（None = 行直接入流）
    r2_ref: Option<String>,
    /// 产出 topic（None = 无产出面）
    output_topic: Option<String>,
    /// bronze 直写回执（committed/table/snapshot_id；None = 未走湖链）
    #[serde(default)]
    bronze_commit: Option<serde_json::Value>,
    /// silver 落湖回执（质量门好行；None = 未走 silver 门）
    #[serde(default)]
    silver_commit: Option<serde_json::Value>,
    /// gold 落湖回执（聚合行；None = 未走 gold 门）
    #[serde(default)]
    gold_commit: Option<serde_json::Value>,
    /// 下游 enqueue 回执（queue 边；None = 无下游门）
    #[serde(default)]
    enqueued: Option<serde_json::Value>,
    workflow_id: String,
    duration_secs: u64,
}

// ---------------------------------------------------------------------------
// 工作流
// ---------------------------------------------------------------------------

#[tracing::instrument(skip(input), fields(workflow_id = tracing::field::Empty))]
async fn run_pipe(input: BatchInput) -> dbos::Result<Vec<PipeReceipt>, PipeError> {
    // OTel 对齐：workflow_id 进 span 字段（sysdb 行 ↔ 遥测面互查键）
    if let Some(id) = dbos::workflow_id() {
        tracing::Span::current().record("workflow_id", id);
    }
    let wf_id = dbos::workflow_id().unwrap_or_default();
    let mut all = Vec::new();

    for (ji, job) in input.jobs.into_iter().enumerate() {
        let started = std::time::Instant::now();
        let job_id = format!("{wf_id}-job{ji}");

        // 白名单解析（无 IO——纯路径形校验）
        let script_path = resolve_script(&job.script)?;

        // step 1: 输入就位（inline 落盘 / r2 下载）
        let (paths, input_kind) = {
            let job2 = job.clone();
            let jid = job_id.clone();
            dbos::step::<(Vec<PathBuf>, String), PipeError, _, _>(
                &format!("shell_fetch_{ji}"),
                move || {
                    let (j, id) = (job2.clone(), jid.clone());
                    async move { fetch_inputs(j, id).await.map_err(dbos::Error::Application) }
                },
            )
            .await?
        };

        // step 2: nu 执行——行体直接走 step 输出（DBOS 判例：恢复时只
        // 重跑未完成 step，跨 step 传值必须自包含可序列化）
        let rows_for_downstream = {
            let paths0 = paths.clone();
            let (sp, jd, wf) = (script_path.clone(), job_id.clone(), wf_id.clone());
            let params = job.params.clone();
            dbos::step::<(Vec<serde_json::Value>, usize), PipeError, _, _>(
                &format!("shell_exec_{ji}"),
                move || {
                    let (sp, ps, jd, wf, pm) = (
                        sp.clone(), paths0.clone(), jd.clone(), wf.clone(), params.clone(),
                    );
                    async move {
                        run_nu(sp, ps, jd, wf, pm).await.map_err(dbos::Error::Application)
                    }
                },
                )
            .await?
        };
        let (rows, batch_bytes) = rows_for_downstream;
        let rows_for_downstream = rows.clone();

        // step 3: 结果入流 + 回执（大对象 R2 引用判例）；bronze_table
        // 门（v2 第③步）：行集走 bronze 直写湖写链替代 Kafka 流边；
        // silver_table 门（v2 第④步）：质量门好行入 silver 层，
        // __rejected 行不落层（回执计数）
        let receipt = {
            let (script, sha, output_topic, wf) = (
                job.script.clone(),
                file_sha(&script_path)?,
                job.output.clone(),
                wf_id.clone(),
            );
            let (jid, ik, bt, bs, st, gt) = (
                job_id.clone(),
                input_kind.clone(),
                job.bronze_table.clone(),
                job.bronze_source.clone().unwrap_or_else(|| job.script.clone()),
                job.silver_table.clone(),
                job.gold_table.clone(),
            );
            let enq = job.enqueue.clone();
            let dur = started.elapsed().as_secs();
            dbos::step_with::<PipeReceipt, PipeError, _, _>(
                &format!("shell_publish_{ji}"),
                worker_core::retry::typed::<PipeError>(),
                move || {
                    let (r, bb, ik, sc, sh, ot, wf, jd, d) = (
                        rows.clone(), batch_bytes, ik.clone(), script.clone(), sha.clone(),
                        output_topic.clone(), wf.clone(), jid.clone(), dur,
                    );
                    let (bt, bs, st, gt) = (bt.clone(), bs.clone(), st.clone(), gt.clone());
                    let enq = enq.clone();
                    async move {
                        publish_results(r, bb, ik, sc, sh, ot, wf, jd, d, bt, bs, st, gt, enq)
                            .await
                            .map_err(dbos::Error::Application)
                    }
                },
                )
            .await?
        };

        // 下游 queue 边（dag-edge-scan-quake 判例）：脚本产出行 = 下游
        // 任务行，逐行 enqueue 到目标 app 的 queue。在 workflow 体、
        // step 外做（判例：step 内 start 被 InsideStep 拒绝；enqueue 在
        // workflow 上下文里是父的检查点——重放拿到同 handle 不重复投）。
        // 每行一个 step：单行投递是原子检查点，失败行不牵连整批
        if let Some(spec) = job.enqueue.as_ref() {
            for (ri, row) in rows_for_downstream.iter().enumerate() {
                let child_id = format!("{}-e{ri}", receipt.job_id);
                dbos::step::<(), PipeError, _, _>(
                    &format!("shell_enqueue_{ji}_{ri}"),
                    move || {
                        let (spec, row) = (spec.clone(), row.clone());
                        let cid = child_id.clone();
                        async move {
                            let mut opts = dbos::EnqueueOptions::new(&spec.queue);
                            opts.workflow_id = Some(cid.as_str());
                            opts.partition_key = Some(
                                spec.partition_key.as_deref().unwrap_or(&spec.queue),
                            );
                            opts.app_name = Some(&spec.app);
                            PIPE_ENQUEUE
                                .get_or_init(|| unreachable!("PIPE_ENQUEUE 在 main 初始化"))
                                .enqueue_with::<serde_json::Value, serde_json::Value, dbos::sysdb::Error>(
                                    dbos::sysdb::types::QualifiedWorkflowName::new(&spec.workflow),
                                    serde_json::json!({"jobs": [row]}),
                                    opts,
                                )
                                .await
                                .map_err(|e| PipeError::Io(format!("enqueue: {e}")))?;
                            Ok(())
                        }
                    },
                )
                .await?;
            }
        }

        all.push(receipt);
    }
    Ok(all)
}

// ---------------------------------------------------------------------------
// 输入面
// ---------------------------------------------------------------------------

/// 白名单解析：文件名必须无路径分隔（拒穿越），拼到 NU_SCRIPT_DIR 下。
/// 存在性由 exec step 的文件读取兜底（fetch/exec 失败即任务失败）
fn resolve_script(name: &str) -> Result<PathBuf, PipeError> {
    if name.is_empty()
        || name.contains('/')
        || name.contains('\\')
        || name.contains("..")
        || !name.ends_with(".nu")
    {
        return Err(PipeError::Shell(format!(
            "脚本名 {name:?} 不在白名单形（须为 NU_SCRIPT_DIR 下的 .nu 文件名）"
        )));
    }
    let dir = std::env::var("NU_SCRIPT_DIR").unwrap_or_else(|_| "/scripts/nu".into());
    Ok(PathBuf::from(dir).join(name))
}

fn file_sha(path: &std::path::Path) -> Result<String, PipeError> {
    let bytes = std::fs::read(path)
        .map_err(|e| PipeError::Io(format!("read script {}: {e}", path.display())))?;
    Ok(sha256_hex(&bytes))
}

/// 输入就位：inline 值落一个 json 文件；r2_refs 逐 key 下载。
/// 返回本地文件路径列表（序 = 引用序，进 job JSON）
async fn fetch_inputs(job: PipeJob, job_id: String) -> Result<(Vec<PathBuf>, String), PipeError> {
    use object_store::ObjectStoreExt;
    let tmp = tmp_dir(&job_id)?;
    tokio::fs::create_dir_all(&tmp)
        .await
        .map_err(|e| PipeError::Io(format!("mkdir {}: {e}", tmp.display())))?;
    match job.input {
        InputSpec::Inline { value } => {
            let p = tmp.join("input-0000.json");
            let s = serde_json::to_vec(&value)
                .map_err(|e| PipeError::Io(format!("serialize inline: {e}")))?;
            tokio::fs::write(&p, s)
                .await
                .map_err(|e| PipeError::Io(e.to_string()))?;
            Ok((vec![p], "inline".into()))
        }
        InputSpec::R2Refs { keys } => {
            let cfg =
                R2Config::from_env().map_err(|e| PipeError::Io(e.to_string()))?;
            let store = build_store(&cfg).map_err(|e| PipeError::Upload(e.to_string()))?;
            let mut paths = Vec::with_capacity(keys.len());
            for (i, key) in keys.iter().enumerate() {
                let obj = object_store::path::Path::from(key.as_str());
                let data = store
                    .get(&obj)
                    .await
                    .map_err(|e| PipeError::Io(format!("get {key}: {e}")))?
                    .bytes()
                    .await
                    .map_err(|e| PipeError::Io(format!("read {key}: {e}")))?;
                let p = tmp.join(format!(
                    "input-{i:04}.{}",
                    key.rsplit('.').next().unwrap_or("bin")
                ));
                tokio::fs::write(&p, &data)
                    .await
                    .map_err(|e| PipeError::Io(e.to_string()))?;
                paths.push(p);
            }
            Ok((paths, "r2_refs".into()))
        }
        InputSpec::TopicRef { topic, .. } => {
            // v2 收网：topic_ref 输入退役（Kafka 边已收）——层间数据走
            // bronze/silver Delta 表（TableRef 输入形）
            let _ = topic;
            return Err(PipeError::Io(
                "topic_ref 输入已随 Kafka 收网退役；层间数据用 r2_refs 或 TableRef（Delta 表）".into(),
            ));
        }
        InputSpec::TableRef { table, since_version, limit } => {
            // v2 表媒边（dag-edge-scan-quake 判例）：delta_lake.py read
            // 子命令拉 Delta 行集 → JSON 数组文件（同 inline 契约：
            // 单文件进 job inputs，脚本 open 该文件）
            let (endpoint, bucket) = {
                let cfg = R2Config::from_env().map_err(|e| PipeError::Io(e.to_string()))?;
                (cfg.endpoint(), cfg.bucket)
            };
            let script = std::env::var("DELTA_LAKE_SCRIPT")
                .unwrap_or_else(|_| "/scripts/delta_lake.py".into());
            let mut args: Vec<String> = vec!["read".into(), table.clone()];
            if let Some(v) = since_version {
                args.push("--since-version".into());
                args.push(v.to_string());
            }
            if let Some(l) = limit {
                args.push("--limit".into());
                args.push(l.to_string());
            }
            let out = tokio::process::Command::new("uv")
                .arg("run").arg(&script)
                .args(&args)
                .env("R2_ACCOUNT_ID", std::env::var("R2_ACCOUNT_ID").unwrap_or_default())
                .env("R2_BUCKET", &bucket)
                .env("R2_ACCESS_KEY_ID", std::env::var("R2_ACCESS_KEY_ID").unwrap_or_default())
                .env("R2_SECRET_ACCESS_KEY", std::env::var("R2_SECRET_ACCESS_KEY").unwrap_or_default())
                .env("AWS_ENDPOINT", &endpoint)
                .kill_on_drop(true)
                .output()
                .await
                .map_err(|e| PipeError::Io(format!("spawn uv read: {e}")))?;
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                return Err(PipeError::Io(format!(
                    "delta read {table}: {}",
                    stderr.chars().take(500).collect::<String>()
                )));
            }
            // NDJSON → JSON 数组文件（脚本契约：单文件 = 行集数组）
            let stdout = String::from_utf8_lossy(&out.stdout);
            let rows: Vec<serde_json::Value> = stdout
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(serde_json::from_str)
                .collect::<Result<_, _>>()
                .map_err(|e| PipeError::Io(format!("NDJSON 行解析: {e}")))?;
            let p = tmp.join("input-0000.json");
            tokio::fs::write(&p, serde_json::to_vec(&rows).unwrap())
                .await
                .map_err(|e| PipeError::Io(e.to_string()))?;
            Ok((vec![p], "table_ref".into()))
        }
    }
}

fn tmp_dir(job_id: &str) -> Result<PathBuf, PipeError> {
    let base = std::env::var("WORKER_TMP_DIR").unwrap_or_else(|_| "/tmp/dbos-shell".into());
    let safe: String = job_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' })
        .collect();
    Ok(PathBuf::from(base).join(safe))
}

// ---------------------------------------------------------------------------
// 执行面
// ---------------------------------------------------------------------------

/// nu 执行器边界（v2 = 内嵌引擎默认；NU_ENGINE=subprocess 回退 v1）。
///
/// v2（nu_embed.rs）：沙盒命令集 + typed 数据流 + 自定义 Rust 命令面，
/// 契约同构（job JSON 进 / 行 JSON 出）平切不动上游。v1 子进程形保留为
/// 回退闸：真·纯 CPU 死循环内嵌引擎无法安全枪毙（ctrl-c 只断检查点），
/// 毒丸场景一键切回可 kill 的进程边界。
async fn run_nu(
    script: PathBuf,
    inputs: Vec<PathBuf>,
    job_id: String,
    wf_id: String,
    params: Option<serde_json::Value>,
) -> Result<(Vec<serde_json::Value>, usize), PipeError> {
    let tmp = tmp_dir(&job_id)?;
    tokio::fs::create_dir_all(&tmp)
        .await
        .map_err(|e| PipeError::Io(e.to_string()))?;
    let job_path = tmp.join("job.json");
    let job = serde_json::json!({
        "job_id": job_id,
        "workflow_id": wf_id,
        "inputs": inputs.iter().map(|p| p.to_string_lossy()).collect::<Vec<_>>(),
        "params": params.unwrap_or(serde_json::Value::Null),
    });
    tokio::fs::write(&job_path, serde_json::to_vec(&job).unwrap())
        .await
        .map_err(|e| PipeError::Io(e.to_string()))?;

    // v2 内嵌（缺省）：进程内 eval，免 spawn
    if std::env::var("NU_ENGINE").unwrap_or_else(|_| "embed".into()) != "subprocess" {
        let script_text =
            tokio::fs::read_to_string(&script)
                .await
                .map_err(|e| PipeError::Shell(format!("read script {}: {e}", script.display())))?;
        let out = nu_embed::run_embedded_timeout(
            &script_text,
            &job_path,
            &job,
            std::time::Duration::from_secs(NU_TIMEOUT_SECS),
        )
        .await
        .map_err(PipeError::Shell)?;
        return parse_rows(out.trim());
    }

    // v1 子进程（回退闸）：nu 死循环脚本是毒丸——kill_on_drop + 时间闸双兜底
    let fut = tokio::process::Command::new("nu")
        .arg(&script)
        .arg(&job_path)
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(
        std::time::Duration::from_secs(NU_TIMEOUT_SECS),
        fut,
    )
    .await
    .map_err(|_| PipeError::Shell(format!("nu 超时 {NU_TIMEOUT_SECS}s（死循环毒丸？）")))?
    .map_err(|e| PipeError::Shell(format!("spawn nu: {e}")))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(PipeError::Shell(format!(
            "nu exit {}: {}",
            out.status,
            stderr.chars().take(500).collect::<String>()
        )));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    parse_rows(stdout.trim())
}

/// stdout → (行体, 批字节量)。接受三种形：{rows:[...]} / 裸数组 / 单对象
fn parse_rows(stdout: &str) -> Result<(Vec<serde_json::Value>, usize), PipeError> {
    if stdout.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let v: serde_json::Value = serde_json::from_str(stdout)
        .map_err(|e| PipeError::Shell(format!("nu stdout 非 JSON: {e}")))?;
    let rows: Vec<serde_json::Value> = match v {
        serde_json::Value::Array(a) => a,
        serde_json::Value::Object(ref o) => match o.get("rows") {
            Some(serde_json::Value::Array(a)) => a.clone(),
            Some(other) => vec![other.clone()],
            None => vec![v.clone()],
        },
        other => vec![other],
    };
    let batch_bytes = serde_json::to_vec(&rows)
        .map_err(|e| PipeError::Shell(format!("re-serialize rows: {e}")))?
        .len();
    Ok((rows, batch_bytes))
}

// ---------------------------------------------------------------------------
// 产出面
// ---------------------------------------------------------------------------

/// 结果入流：批 ≤ 阈值 → 逐行 produce_json；> 阈值 → 整批 R2 + 单条引用行。
/// 空批不发（毒丸判例）。
/// bronze_table 门（v2 第③步）：行集走 bronze 直写（staging parquet →
/// bronze_lake.py commit），替代 Kafka 流边——`_batch_id` = job_id
/// （workflow 内确定性，step 重放预查跳过）。bronze 与 output topic
/// 可同时设（双轨对账期）；都无则只回执。
#[allow(clippy::too_many_arguments)]
async fn publish_results(
    rows: Vec<serde_json::Value>,
    batch_bytes: usize,
    input_kind: String,
    script: String,
    script_sha: String,
    output_topic: Option<String>,
    wf_id: String,
    job_id: String,
    duration_secs: u64,
    bronze_table: Option<String>,
    bronze_source: String,
    silver_table: Option<String>,
    gold_table: Option<String>,
    enqueue: Option<EnqueueSpec>,
) -> Result<PipeReceipt, PipeError> {
    // bronze 直写优先（湖链）：空批跳（bronze_lake empty_batch 语义一致）
    let mut bronze_commit = None;
    if let Some(table) = &bronze_table {
        if !rows.is_empty() {
            let cfg = R2Config::from_env().map_err(|e| PipeError::Io(e.to_string()))?;
            let receipt = worker_core::lake::commit_bronze(
                &cfg,
                table,
                &job_id,
                &wf_id,
                &bronze_source,
                &script, // source_ref = 产线脚本名（血缘锚）
                &rows,
                true, // create_if_missing：shell 产线首建制自由生长
            )
            .await
            .map_err(|e| PipeError::Upload(format!("bronze commit: {e}")))?;
            bronze_commit = Some(receipt);
        }
    }

    // silver 落湖门（v2 第④步）：质量门好行入 silver 层（__rejected
    // 行不落层——毒丸单条处决判例，rejected 计数进回执）
    let mut silver_commit = None;
    if let Some(table) = &silver_table {
        let good: Vec<&serde_json::Value> = rows
            .iter()
            .filter(|r| r.get("__rejected").and_then(|v| v.as_bool()) != Some(true))
            .collect();
        if !good.is_empty() {
            let cfg = R2Config::from_env().map_err(|e| PipeError::Io(e.to_string()))?;
            let good_owned: Vec<serde_json::Value> = good.into_iter().cloned().collect();
            let receipt = worker_core::lake::commit_layer(
                "silver",
                &cfg,
                table,
                &job_id,
                &wf_id,
                &bronze_source,
                &script,
                &good_owned,
                true, // create_if_missing：silver 产线首建制自由生长
            )
            .await
            .map_err(|e| PipeError::Upload(format!("silver commit: {e}")))?;
            silver_commit = Some(receipt);
        }
    }

    // gold 落湖门（v2 第④步）：聚合行入 gold 层（gold-aggregate 产出——
    // 纯函数 F(输入, params) 的落库面；重建 diff=0 验收基础）
    let mut gold_commit = None;
    if let Some(table) = &gold_table {
        if !rows.is_empty() {
            let cfg = R2Config::from_env().map_err(|e| PipeError::Io(e.to_string()))?;
            let receipt = worker_core::lake::commit_layer(
                "gold",
                &cfg,
                table,
                &job_id,
                &wf_id,
                &bronze_source,
                &script,
                &rows,
                true,
            )
            .await
            .map_err(|e| PipeError::Upload(format!("gold commit: {e}")))?;
            gold_commit = Some(receipt);
        }
    }

    let r2_ref = None;
    // v2 收网：output_topic 流边退役（Kafka 收网）——产出面=
    // bronze/silver/gold Delta（bronze_table/silver_table/gold_table 门）+
    // 下游 queue 边（enqueue 门）；大对象仍走 R2 引用。
    let _ = (batch_bytes, output_topic.clone());
    let n_rows = rows.len();

    // 下游门回执（实际 enqueue 由 run_pipe 主循环 step 外做——判例见
    // run_pipe 尾部注释；此处只记意图与目标）
    let enqueued = enqueue.as_ref().map(|spec| {
        serde_json::json!({
            "queue": spec.queue, "app": spec.app, "workflow": spec.workflow,
            "rows": n_rows,
        })
    });

    let receipt = PipeReceipt {
        job_id: job_id.clone(),
        script,
        script_sha256: script_sha,
        rows: n_rows,
        input_kind,
        r2_ref,
        output_topic,
        bronze_commit,
        silver_commit,
        gold_commit,
        enqueued,
        workflow_id: wf_id,
        duration_secs,
    };
    // v2 收网：回执经 DBOS workflow output（sysdb 直查）——不再 produce
    Ok(receipt)
}

// ---------------------------------------------------------------------------
// parse + main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging("worker-pipe");

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let _workflow = dbos.register_workflow("run_pipe", run_pipe)?;

    // 下游 enqueue 面（dag-edge-scan-quake）：nameless Client 直投目标
    // app 的 queue（control enqueue_queue 同形——三界面同 core 判例）
    {
        let rt = tokio::runtime::Handle::current();
        let _ = rt;
        tokio::task::spawn(async {
            if let Ok(client) = dbos::Client::connect(dbos::ClientConfig {
                app_name: None,
                ..dbos::ClientConfig::from_env()
            })
            .await
            {
                let _ = PIPE_ENQUEUE.set(client);
                tracing::info!("pipe enqueue client 就绪");
            } else {
                tracing::warn!("pipe enqueue client 连接失败（下游 enqueue 门任务将失败）");
            }
        });
    }

    // v2 queue 边试点（dbos-native-v2 裁决，2027-01-01）：nu 任务双轨——
    // QUEUE_EDGE=1 时走 DBOS 原生 queue（无 Kafka 依赖），control 的
    // /api/v1/pipe/jobs 直 enqueue；缺省仍走 topic poller（灰度对账）。
    // 队列闸：worker_concurrency=2（本进程并发帽；单写者语义由脚本幂等保）。
    if std::env::var("QUEUE_EDGE").unwrap_or_default() == "1" {
        dbos.launch().await?;
        dbos.register_queue(
            "pipe",
            dbos::QueueOptions {
                worker_concurrency: Some(2),
                ..Default::default()
            },
            dbos::QueueConflict::UpdateIfLatestVersion,
        )
        .await?;
        tracing::info!(queue = "pipe", "queue edge mode（无 Kafka 消费）");
        // 表媒边（v2-gold-quickwit-index）：silver Delta 表 → Quickwit
        // 增量同步循环（水位=Delta 版本；SILVER_SYNC 环境变量门，
        // "table:uri,index" 形可多对逗号分隔；tick 间隔缺省 300s）
        if let Ok(pairs) = std::env::var("SILVER_SYNC") {
            let interval: u64 = std::env::var("SILVER_SYNC_INTERVAL_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(300);
            tokio::spawn(async move {
                loop {
                    for pair in pairs.split(',') {
                        let mut it = pair.trim().splitn(2, ':');
                        let (Some(table), Some(uri)) = (it.next(), it.next()) else {
                            continue;
                        };
                        // quickwit 打网关（owner 裁定：quickwit API 收归 caddy）
                        let out = tokio::process::Command::new("uv")
                            .args(["run", "/scripts/silver_sync.py", uri, table])
                            .env("QUICKWIT_URL", std::env::var("QUICKWIT_URL").unwrap_or_else(|_| "http://gateway:80".into()))
                            .output()
                            .await;
                        match out {
                            Ok(o) if o.status.success() => {
                                let last = String::from_utf8_lossy(&o.stdout)
                                    .lines().rev().find(|l| l.starts_with('{'))
                                    .unwrap_or_default().to_owned();
                                tracing::info!(table, uri, result = %last, "silver sync tick");
                            }
                            _ => tracing::warn!(table, uri, "silver sync tick failed"),
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(interval)).await;
                }
            });
        }
        return worker_core::app::serve_admin(APP_NAME, 3009, dbos).await;
    }

    Ok(()) // queue 边唯一形态（bus-retire 收网）
}

#[cfg(test)]
mod tests {
    #[test]
    fn classifies_transient_vs_permanent() {
        use super::*;
        use worker_core::retry::TransientError;
        // 脚本错全永久（含 nu 超时——重试同结果且退避占分区）
        assert!(!PipeError::Shell("nu 脚本退出码 1: type error".into()).is_transient());
        assert!(!PipeError::Shell("nu 执行超时 (300s)".into()).is_transient());
        assert!(!PipeError::Io("read avsc".into()).is_transient());
        // 网络面瞬态
        assert!(
            PipeError::Kafka("broker 拒绝 (topic=nu-done part=0 code=7)".into()).is_transient()
        );
        assert!(PipeError::Upload("connection reset".into()).is_transient());
    }

    use super::*;

    #[test]
    fn envelope_parses_inline() {
        let j: PipeJob = serde_json::from_str(
            r#"{"script":"rows-identity.nu","input":{"kind":"inline","value":{"a":1}}}"#,
        )
        .unwrap();
        assert_eq!(j.script, "rows-identity.nu");
        assert!(matches!(j.input, InputSpec::Inline { .. }));
        assert!(j.output.is_none());
        assert!(j.params.is_none());
    }

    #[test]
    fn envelope_parses_r2refs_with_output() {
        let j: PipeJob = serde_json::from_str(
            r#"{"script":"html-to-text.nu","input":{"kind":"r2_refs","keys":["raw/a.html"]},"output":"pages"}"#,
        )
        .unwrap();
        assert!(matches!(j.input, InputSpec::R2Refs { .. }));
        assert_eq!(j.output.as_deref(), Some("pages"));
    }

    #[test]
    fn script_whitelist_rejects_traversal_and_inline_body() {
        assert!(resolve_script("../evil.nu").is_err());
        assert!(resolve_script("sub/dir/evil.nu").is_err());
        assert!(resolve_script("notnu.txt").is_err());
        assert!(resolve_script("").is_err());
        // 合法形：纯文件名
        let p = resolve_script("html-to-text.nu").unwrap();
        assert!(p.ends_with("html-to-text.nu"));
    }

    #[test]
    fn stdout_rows_three_shapes() {
        // {rows: [...]}
        let (rows, bb) = parse_rows(r#"{"rows":[{"k":1},{"k":2}]}"#).unwrap();
        assert_eq!((rows.len(), bb > 0), (2, true));
        // 裸数组
        let (rows, _) = parse_rows(r#"[1,2,3]"#).unwrap();
        assert_eq!(rows.len(), 3);
        // 单对象
        let (rows, _) = parse_rows(r#"{"x":9}"#).unwrap();
        assert_eq!(rows.len(), 1);
        // rows 键非数组（单值升行）
        let (rows, _) = parse_rows(r#"{"rows":5}"#).unwrap();
        assert_eq!(rows.len(), 1);
        // 空
        let (rows, bb) = parse_rows("").unwrap();
        assert_eq!((rows.len(), bb), (0, 0));
    }

    #[test]
    fn receipt_serializes() {
        let r = PipeReceipt {
            job_id: "j".into(),
            script: "html-to-text.nu".into(),
            script_sha256: "abc".into(),
            rows: 3,
            input_kind: "r2_refs".into(),
            r2_ref: None,
            output_topic: Some("pages".into()),
            bronze_commit: None,
            silver_commit: None,
            gold_commit: None,
            enqueued: None,
            workflow_id: "w".into(),
            duration_secs: 4,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["rows"], 3);
        assert_eq!(v["script_sha256"], "abc");
    }
}
