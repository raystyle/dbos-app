//! nu 内嵌引擎 v2（nu-embed-v2 判例：how-to-embed-nu p4 沙盒形吸收）。
//!
//! v1 子进程（`nu <script> <job.json>`）→ v2 进程内 eval：
//! - 沙盒命令集：语言核（nu-cmd-lang create_default_context）+ 显式
//!   curated 过滤/字符串/路径命令——网络/进程/写盘命令一律不注册
//! - 契约平切：仍写 job.json + 脚本尾部追加 `main <job_path>`——
//!   现有白名单脚本零改动（验收：rows-identity/html-to-text 对齐 v1）
//! - typed 面：job manifest 以 nu Value 注入 Stack env（`$env.JOB`），
//!   自定义 Rust 命令 `job` 取用——新脚本免 job.json 文件往返
//! - 超时：eval 同步（spawn_blocking）+ 引擎 ctrl-c AtomicBool 定时
//!   翻转（长管道迭代检查点中断）；纯 CPU 死循环兜底走
//!   NU_ENGINE=subprocess 回退闸（v1 路径保留）
//! - 版本锁组：nu-*/=0.101.0 对齐容器 nushell 0.101 方言（升级须整组）

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use nu_engine::CallExt;
use nu_protocol::debugger::WithoutDebug;
use nu_protocol::engine::{EngineState, Stack, StateWorkingSet};
use nu_protocol::{PipelineData, ShellError, Span, Value};

/// 进程级引擎：命令集构建一次后冻结（EngineState Arc 重，克隆廉价）
fn engine() -> Result<&'static EngineState, String> {
    static ENGINE: OnceLock<Result<EngineState, String>> = OnceLock::new();
    ENGINE
        .get_or_init(build_engine)
        .as_ref()
        .map_err(|e| e.clone())
}

/// 沙盒命令面：语言核 + 两脚本族（rows-identity/html-to-text）实测所需。
/// 新脚本需要新命令 → 在此显式扩（注册面即审计面）
fn build_engine() -> Result<EngineState, String> {
    // 语言核：def/let/if/mut/describe 等（nu-cmd-lang 全量——语言件，
    // 无 IO 面）
    let mut engine = nu_cmd_lang::create_default_context();

    // curated 命令集（nu-command no-default-features：filters/strings/
    // conversions/path 模块无 os 门——uu_*/uucore 镜像污染与网络栈全数
    // 不进构建；filesystem 的 open 由自研 OpenCommand 替位）
    use nu_command::{
        All, Each, First, FromJson, Get, Items, Last, Length, MathSum, Parse,
        Reduce, Sort, ToJson, ToText, Uniq, Upsert, Where, Wrap,
        IntoInt, IntoString, Seq, Skip, Take, SplitRow,
        Path as PathCmd, PathBasename, Str as StrCmd, StrJoin, StrLength, StrReplace,
        StrContains, StrStartsWith, StrTrim,
    };
    let delta = {
        let mut ws = StateWorkingSet::new(&engine);
        // 过滤器（p4 判例子集 + Default）
        ws.add_decl(Box::new(Each));
        ws.add_decl(Box::new(First));
        ws.add_decl(Box::new(Get));
        ws.add_decl(Box::new(Length));
        ws.add_decl(Box::new(nu_command::Default));
        ws.add_decl(Box::new(Wrap));
        // 字符串/解析（html-to-text 正则清洗面）
        ws.add_decl(Box::new(StrCmd));
        ws.add_decl(Box::new(StrLength));
        ws.add_decl(Box::new(StrReplace));
        ws.add_decl(Box::new(StrTrim));
        ws.add_decl(Box::new(Parse));
        // 路径（basename 判例）
        ws.add_decl(Box::new(PathCmd));
        ws.add_decl(Box::new(PathBasename));
        // 序列化出口
        ws.add_decl(Box::new(ToJson));
        // silver 质量门族（worker-pipe 更名判例 2027-01-01）：where 行过滤 +
        // from json payload 展开 + upsert 血缘信封 + str join/starts-with 断言
        ws.add_decl(Box::new(Where));
        ws.add_decl(Box::new(FromJson));
        ws.add_decl(Box::new(Upsert));
        ws.add_decl(Box::new(StrJoin));
        ws.add_decl(Box::new(StrStartsWith));
        ws.add_decl(Box::new(StrContains));
        // gold 聚合族（v2-gold-pipeline 判例 2027-01-01）：reduce 折叠 +
        // items 聚合声明遍历 + sort/min/max + math sum + uniq + into
        // int/string + to text（0.101 无 get -o，方言判例见脚本注释）
        ws.add_decl(Box::new(Reduce));
        ws.add_decl(Box::new(All));
        ws.add_decl(Box::new(Last));
        ws.add_decl(Box::new(Items));
        ws.add_decl(Box::new(Sort));
        ws.add_decl(Box::new(MathSum));
        ws.add_decl(Box::new(Uniq));
        ws.add_decl(Box::new(IntoInt));
        ws.add_decl(Box::new(IntoString));
        ws.add_decl(Box::new(ToText));
        // 批切族（dag-edge-scan-quake 判例 2027-01-01）：seq 序号 +
        // skip/take 分页——100 IP/批 quake 圈定任务的切片面
        ws.add_decl(Box::new(Seq));
        ws.add_decl(Box::new(Skip));
        ws.add_decl(Box::new(Take));
        // split row（IP 四段切——0.101 str split 子命令形是 split row）
        ws.add_decl(Box::new(SplitRow));
        // 自定义 Rust 命令面：job（typed manifest）+ open（白名单读）
        ws.add_decl(Box::new(JobCommand));
        ws.add_decl(Box::new(OpenCommand));
        ws.render()
    };
    engine
        .merge_delta(delta)
        .map_err(|e| format!("merge curated commands: {e}"))?;
    Ok(engine)
}

// ---------------------------------------------------------------------------
// 自定义 Rust 命令：job —— typed 数据流入口
// ---------------------------------------------------------------------------

/// `job` 命令：返回 Rust 侧注入 Stack env 的 job manifest（nu Value 直达，
/// 免 job.json 文件往返）。新脚本形：`let job = job`（旧脚本 `open $job_path`
/// 继续兼容——文件照写，双轨过渡）
#[derive(Clone)]
struct JobCommand;

impl nu_protocol::engine::Command for JobCommand {
    fn name(&self) -> &str {
        "job"
    }
    fn signature(&self) -> nu_protocol::Signature {
        nu_protocol::Signature::build(self.name())
            .category(nu_protocol::Category::Custom("worker-pipe".into()))
    }
    fn description(&self) -> &str {
        "worker-pipe 注入的 job manifest（job_id/workflow_id/inputs/params）"
    }
    fn run(
        &self,
        _engine_state: &EngineState,
        stack: &mut Stack,
        _call: &nu_protocol::engine::Call<'_>,
        _input: PipelineData,
    ) -> Result<PipelineData, nu_protocol::ShellError> {
        stack
            .get_env_var(_engine_state, "JOB")
            .cloned()
            .map(|v| PipelineData::Value(v, None))
            .ok_or_else(|| nu_protocol::ShellError::GenericError {
                error: "job 未注入".into(),
                msg: "内嵌引擎仅在 worker-pipe 任务上下文中注入 $env.JOB".into(),
                span: Some(Span::unknown()),
                help: Some("旧脚本形继续用 open $job_path".into()),
                inner: vec![],
            })
    }
}

// ---------------------------------------------------------------------------
// 自定义 Rust 命令：open —— 沙盒内唯一 IO 读面
// ---------------------------------------------------------------------------

/// 白名单 `open`（替位 nu-command os-gated 的 Open）：`open <path>` 先试
/// JSON 解析、失败回退 utf8 字符串；`open --raw <path>` 直出字符串。
/// 与 v1 全量 nu 的实测差异面：内容探测从全家桶缩到 JSON/文本二择
/// （白名单脚本输入就是 .json/.html，无其他格式需求）
#[derive(Clone)]
struct OpenCommand;

impl nu_protocol::engine::Command for OpenCommand {
    fn name(&self) -> &str {
        "open"
    }
    fn signature(&self) -> nu_protocol::Signature {
        nu_protocol::Signature::build(self.name())
            .rest(
                "path",
                nu_protocol::SyntaxShape::String,
                "文件路径（相对当前目录）",
            )
            .switch("raw", "直读原始字节为字符串（不试 JSON）", Some('r'))
            .category(nu_protocol::Category::FileSystem)
    }
    fn description(&self) -> &str {
        "worker-pipe 沙盒 open：JSON 探测回退文本（--raw 直读字符串）"
    }
    fn run(
        &self,
        _engine_state: &EngineState,
        _stack: &mut Stack,
        call: &nu_protocol::engine::Call<'_>,
        _input: PipelineData,
    ) -> Result<PipelineData, nu_protocol::ShellError> {
        use nu_protocol::Spanned;
        let mut paths: Vec<Spanned<String>> = call
            .rest(_engine_state, _stack, 0)
            .map_err(|_| bad_open(call))?;
        let raw = call.has_flag(_engine_state, _stack, "raw").unwrap_or(false);
        let span = call.head;
        let Some(p) = paths.drain(..).next() else {
            return Err(bad_open(call));
        };
        let bytes = std::fs::read(&p.item).map_err(|e| nu_protocol::ShellError::GenericError {
            error: format!("open {}: {e}", p.item),
            msg: "读失败".into(),
            span: Some(p.span),
            help: None,
            inner: vec![],
        })?;
        let value = if raw {
            Value::string(String::from_utf8_lossy(&bytes).into_owned(), span)
        } else {
            match serde_json::from_slice::<serde_json::Value>(&bytes) {
                Ok(v) => json_to_nu(&v),
                // 非 JSON：文本形（html 等清洗输入的主形态）
                Err(_) => Value::string(String::from_utf8_lossy(&bytes).into_owned(), span),
            }
        };
        Ok(PipelineData::Value(value, None))
    }
    fn is_const(&self) -> bool {
        false
    }
}

fn bad_open(call: &nu_protocol::engine::Call<'_>) -> nu_protocol::ShellError {
    nu_protocol::ShellError::GenericError {
        error: "open 需要一个路径参数".into(),
        msg: "沙盒 open 只接受单路径 + --raw".into(),
        span: Some(call.head),
        help: None,
        inner: vec![],
    }
}

// ---------------------------------------------------------------------------
// JSON ↔ nu Value
// ---------------------------------------------------------------------------

/// serde_json Value → nu Value（typed 桥；Span 全 unknown——数据无源码位）
fn json_to_nu(v: &serde_json::Value) -> Value {
    let span = Span::unknown();
    match v {
        serde_json::Value::Null => Value::nothing(span),
        serde_json::Value::Bool(b) => Value::bool(*b, span),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::int(i, span)
            } else {
                Value::float(n.as_f64().unwrap_or(0.0), span)
            }
        }
        serde_json::Value::String(s) => Value::string(s.clone(), span),
        serde_json::Value::Array(a) => {
            Value::list(a.iter().map(json_to_nu).collect(), span)
        }
        serde_json::Value::Object(m) => {
            let record = m
                .iter()
                .map(|(k, v)| (k.clone(), json_to_nu(v)))
                .collect::<Vec<_>>();
            Value::record(record.into_iter().collect(), span)
        }
    }
}

// ---------------------------------------------------------------------------
// 错误渲染与白名单扫描（evo 2027-01-02 nu 诊断改进）
// ---------------------------------------------------------------------------

/// parse/compile 错误 → miette 渲染（带行号/列号/源码片段）。
/// ParseError/CompileError 不是 ShellError——包成 GenericError 走同一
/// format_shell_error 渲染器（吸收 nu-protocol 判例：Display 只有短标题，
/// miette label 里才有定位）
fn render_parse_error(ws: &StateWorkingSet, e: &nu_protocol::ParseError) -> String {
    use nu_protocol::ParseError;
    let _ = ParseError::UnexpectedKeyword;
    let shell_err = ShellError::GenericError {
        error: format!("parse: {e}"),
        msg: e.to_string(),
        span: Some(e.span()),
        help: None,
        inner: vec![],
    };
    let _ = ws; // StateWorkingSet 已在调用方持有；miette 源码经 format_shell_error 内部取
    nu_protocol::format_shell_error(ws, &shell_err)
}

// ---------------------------------------------------------------------------
// 执行面
// ---------------------------------------------------------------------------

/// 内嵌执行一个白名单脚本（契约同构 v1：脚本尾部 main <job_path>，
/// 返回 stdout 形字符串——上游 parse_rows 不动）。
/// `timeout` 到点翻转引擎 ctrl-c：长管道（each/str 迭代）检查点中断。
pub fn run_embedded(
    script_text: &str,
    job_path: &Path,
    job: &serde_json::Value,
    timeout: Duration,
) -> Result<String, String> {
    let engine_state = engine()?.clone();

    // 组源：脚本 + 尾部 main 调用（path 以 nu 字符串字面量注入，JSON
    // 编码天然处理反斜杠/引号）
    let path_lit = serde_json::to_string(&job_path.to_string_lossy())
        .unwrap_or_else(|_| "\"\"".into());
    let source = format!("{script_text}\nmain {path_lit}");

    // parse（含 parse/compile 错误早爆）
    // 错误渲染（owner 收账 2027-01-02 evo：三种噪声形同根因——裸 Display
    // 丢行号/help/源码片段。吸收 nu-protocol format_shell_error 判例：
    // miette 渲染带 line:col + 源码定位；parse/compile 错误先包成带
    // span 的 ShellError::GenericError 走同一渲染器。ANSI 关——容器
    // 日志无色噪声）
    let mut ws = StateWorkingSet::new(&engine_state);
    let block = nu_parser::parse(&mut ws, None, source.as_bytes(), false);
    if let Some(e) = ws.parse_errors.first() {
        return Err(render_parse_error(&ws, e));
    }
    if let Some(e) = ws.compile_errors.first() {
        // 0.101 判例(实测修正 researcher 报告):未知裸词在 compile 期即报
        // RunExternalNotFound{span}(非 eval 期)——AST 预扫描永不到达。
        // 名字从源码 span 切出,报白名单面
        if let nu_protocol::CompileError::RunExternalNotFound { span } = e {
            let name: String = source
                .get(span.start..span.end)
                .map(|s| s.to_string())
                .unwrap_or_else(|| "?".into());
            return Err(format!(
                "nu 沙盒白名单外命令 `{name}`(源码偏移 {}..{})——在 nu_embed.rs build_engine 注册面扩白名单",
                span.start, span.end
            ));
        }
        let shell_err = ShellError::GenericError {
            error: format!("compile: {e}"),
            msg: e.to_string(),
            span: None,
            help: None,
            inner: vec![],
        };
        return Err(nu_protocol::format_shell_error(&ws, &shell_err));
    }

    // render 先行出作用域（释放借用）再 merge
    let delta = ws.render();
    let mut engine_state = engine_state;
    engine_state
        .merge_delta(delta)
        .map_err(|e| format!("merge delta: {e}"))?;

    // ctrl-c 定时翻转（eval 检查点中断面；0.101 形：set_signals）。
    // 看门狗线程 park timeout 后拉闸——eval 早完则翻转无的放矢（引擎是
    // 本次克隆，闸后即弃），线程自灭不泄漏
    let ctrlc = Arc::new(AtomicBool::new(false));
    engine_state.set_signals(nu_protocol::Signals::new(ctrlc.clone()));
    {
        let flag = ctrlc.clone();
        std::thread::spawn(move || {
            std::thread::park_timeout(timeout);
            flag.store(true, Ordering::Relaxed);
        });
    }

    let mut stack = Stack::new();
    // typed 注入：$env.JOB（自定义 job 命令的取用源）
    stack.add_env_var("JOB".into(), json_to_nu(job));

    let data = nu_engine::eval_block_with_early_return::<WithoutDebug>(
        &engine_state,
        &mut stack,
        &block,
        PipelineData::empty(),
    )
    .map_err(|e| {
        // eval 错误走 miette 渲染（行号+源码）——吸收 format_shell_error
        let ws2 = StateWorkingSet::new(&engine_state);
        nu_protocol::format_shell_error(&ws2, &e)
    })?;

    let value = data
        .into_value(Span::unknown())
        .map_err(|e| format!("nu result: {e}"))?;
    match value {
        Value::String { val, .. } => Ok(val),
        // 非 String 结果：结构化行直接 JSON 化（上游 parse_rows 三形兼容）
        other => serde_json::to_string(&nu_to_json(&other)).map_err(|e| e.to_string()),
    }
}

/// 带超时的包装（spawn_blocking 内跑 eval；到点翻 ctrlc，管道检查点
/// 中断返回错误）。真·纯 CPU 死循环无法安全枪毙——残风险由
/// NU_ENGINE=subprocess 回退闸兜底（判例注释见 run_nu）
pub async fn run_embedded_timeout(
    script_text: &str,
    job_path: &Path,
    job: &serde_json::Value,
    timeout: Duration,
) -> Result<String, String> {
    let script = script_text.to_owned();
    let path = job_path.to_owned();
    let job = job.clone();
    let handle = tokio::task::spawn_blocking(move || run_embedded(&script, &path, &job, timeout));
    match tokio::time::timeout(timeout, handle).await {
        Ok(res) => res.map_err(|e| format!("eval task: {e}"))?,
        Err(_) => Err(format!("nu 内嵌超时 {timeout:?}（ctrl-c 已翻；死循环毒丸走 NU_ENGINE=subprocess）")),
    }
}

/// nu Value → serde_json（非 String 结果的序列化出口）
fn nu_to_json(v: &Value) -> serde_json::Value {
    match v {
        Value::Bool { val, .. } => serde_json::Value::Bool(*val),
        Value::Int { val, .. } => serde_json::Value::Number((*val).into()),
        Value::Float { val, .. } => serde_json::Number::from_f64(*val)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::String { val, .. } => serde_json::Value::String(val.clone()),
        Value::List { vals, .. } => serde_json::Value::Array(vals.iter().map(nu_to_json).collect()),
        Value::Record { val, .. } => {
            let mut m = serde_json::Map::new();
            for (k, v) in val.iter() {
                m.insert(k.clone(), nu_to_json(v));
            }
            serde_json::Value::Object(m)
        }
        _ => serde_json::Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embeds_rows_identity_parity() {
        // 内联 params.rows 透传（rows-identity.nu 的 params 路径）
        let script =
            std::fs::read_to_string("../../deploy/scripts/nu/rows-identity.nu").unwrap();
        let dir = std::env::temp_dir().join("nu-embed-test-rows");
        std::fs::create_dir_all(&dir).unwrap();
        let job_path = dir.join("job.json");
        let job = serde_json::json!({
            "job_id": "t1", "workflow_id": "w1", "inputs": [],
            "params": {"rows": [{"k": 1}, {"k": 2}]},
        });
        std::fs::write(&job_path, serde_json::to_vec(&job).unwrap()).unwrap();
        let out = run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(parsed["rows"][0]["k"], 1);
        assert_eq!(parsed["rows"][1]["k"], 2);
    }

    #[test]
    fn embeds_html_to_text_parity() {
        let script =
            std::fs::read_to_string("../../deploy/scripts/nu/html-to-text.nu").unwrap();
        let dir = std::env::temp_dir().join("nu-embed-test-html");
        std::fs::create_dir_all(&dir).unwrap();
        let html_path = dir.join("page.html");
        std::fs::write(
            &html_path,
            "<html><head><title>T1</title><style>.x{}</style></head><body><p>hello</p><script>bad()</script><p>world</p></body></html>",
        )
        .unwrap();
        let job_path = dir.join("job.json");
        let job = serde_json::json!({
            "job_id": "t2", "workflow_id": "w2",
            "inputs": [html_path.to_string_lossy()], "params": null,
        });
        std::fs::write(&job_path, serde_json::to_vec(&job).unwrap()).unwrap();
        let out = run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        let row = &parsed["rows"][0];
        assert_eq!(row["title"], "T1");
        assert_eq!(row["source"], "page.html");
        let text = row["text"].as_str().unwrap();
        assert!(text.contains("hello") && text.contains("world"), "{text}");
        assert!(!text.contains("bad()"), "script 剥除: {text}");
        assert_eq!(row["chars"], text.chars().count() as i64);
    }

    /// 裸 eval（无 main 追加）——沙盒拒绝面测试用
    fn eval_raw(code: &str) -> Result<Value, String> {
        let engine_state = build_engine().unwrap().clone();
        let mut ws = StateWorkingSet::new(&engine_state);
        let block = nu_parser::parse(&mut ws, None, code.as_bytes(), false);
        if let Some(e) = ws.parse_errors.first() {
            return Err(format!("parse: {e}"));
        }
        let delta = ws.render();
        let mut engine_state = engine_state;
        engine_state
            .merge_delta(delta)
            .map_err(|e| format!("merge: {e}"))?;
        let mut stack = Stack::new();
        nu_engine::eval_block_with_early_return::<WithoutDebug>(
            &engine_state,
            &mut stack,
            &block,
            PipelineData::empty(),
        )
        .map_err(|e| format!("eval: {e}"))?
        .into_value(Span::unknown())
        .map_err(|e| format!("value: {e}"))
    }

    #[test]
    fn sandbox_rejects_unregistered_commands() {
        // 未注册命令（网络/进程/写盘族）eval 期拒——外部命令兜底无
        // run-external 可用（p4 沙盒判例同款）；parse 期不爆是 nu 语义
        assert!(eval_raw("http get https://evil.example").is_err(), "http get 须被拒");
        assert!(eval_raw("rm -rf /").is_err(), "rm 须被拒");
        assert!(eval_raw("save out.txt").is_err(), "save 须被拒");
        // 注册面正常工作（对照组）
        assert!(eval_raw("\" hi \" | str trim").is_ok(), "str trim 应可用");
    }
}

#[cfg(test)]
mod bench {
    use super::*;
    use std::time::Instant;

    /// v1 子进程 vs v2 内嵌基准（cargo test --ignored --nocapture 跑）：
    /// rows-identity 同一 job，各 30 轮取总/均值。v1 用本机 nu（版本
    /// 与容器 0.101 不同——spawn+启动成本代表面，非字节金标）
    #[test]
    #[ignore]
    fn bench_embed_vs_subprocess() {
        let script =
            std::fs::read_to_string("../../deploy/scripts/nu/rows-identity.nu").unwrap();
        let dir = std::env::temp_dir().join("nu-embed-bench");
        std::fs::create_dir_all(&dir).unwrap();
        let job_path = dir.join("job.json");
        let job = serde_json::json!({
            "job_id": "b", "workflow_id": "b", "inputs": [],
            "params": {"rows": [{"x": 1}]},
        });
        std::fs::write(&job_path, serde_json::to_vec(&job).unwrap()).unwrap();

        // 预热（引擎 OnceLock + 脚本 parse 缓存面）
        run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();

        let n = 30;
        let t0 = Instant::now();
        for _ in 0..n {
            run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();
        }
        let embed_total = t0.elapsed();

        let v2 = tokio::runtime::Runtime::new().unwrap();
        let t1 = Instant::now();
        for _ in 0..n {
            v2.block_on(async {
                let out = tokio::process::Command::new("nu")
                    .arg("../../deploy/scripts/nu/rows-identity.nu")
                    .arg(&job_path)
                    .output()
                    .await
                    .unwrap();
                assert!(out.status.success());
            });
        }
        let sub_total = t1.elapsed();

        println!(
            "v2 embed:  total {embed_total:?}  avg {} µs",
            embed_total.as_micros() / n
        );
        println!(
            "v1 subprocess: total {sub_total:?}  avg {} µs  (本机 nu {})",
            sub_total.as_micros() / n,
            String::from_utf8_lossy(&std::process::Command::new("nu").arg("--version").output().unwrap().stdout).trim().to_string(),
        );
    }
}

#[cfg(test)]
mod golden {
    use super::*;

    /// 字节金标对齐（cargo test --ignored --nocapture）：/tmp/nu-parity
    /// fixtures 与 pi 容器 nu 0.101 v1 输出 out-v1.json/hout-v1.json 对 diff
    #[test]
    #[ignore]
    fn golden_vs_v1() {
        let base = std::path::Path::new("/tmp/nu-parity");
        let rows_script =
            std::fs::read_to_string("../../deploy/scripts/nu/rows-identity.nu").unwrap();
        let html_script =
            std::fs::read_to_string("../../deploy/scripts/nu/html-to-text.nu").unwrap();
        let job: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(base.join("job.json")).unwrap())
                .unwrap();
        let hjob: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(base.join("hjob.json")).unwrap())
                .unwrap();
        let out = run_embedded(
            &rows_script,
            &base.join("job.json"),
            &job,
            Duration::from_secs(30),
        )
        .unwrap();
        std::fs::write(base.join("out-embed.json"), &out).unwrap();
        let hout = run_embedded(
            &html_script,
            &base.join("hjob.json"),
            &hjob,
            Duration::from_secs(30),
        )
        .unwrap();
        std::fs::write(base.join("hout-embed.json"), &hout).unwrap();
        println!("written /tmp/nu-parity/out-embed.json + hout-embed.json");
    }
}
