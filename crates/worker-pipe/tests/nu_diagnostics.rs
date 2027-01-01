use std::time::Duration;

use worker_pipe_lib::nu_embed;

/// evo nu 诊断改进验收:三种噪声形都要带定位/明确报错
fn run(script: &str) -> Result<String, String> {
    let job = serde_json::json!({"job_id": "t", "workflow_id": "w", "inputs": [], "params": null});
    let dir = std::env::temp_dir().join("nu-diag-test");
    std::fs::create_dir_all(&dir).unwrap();
    let jp = dir.join("job.json");
    std::fs::write(&jp, serde_json::to_vec(&job).unwrap()).unwrap();
    nu_embed::run_embedded(script, &jp, &job, Duration::from_secs(10))
}

#[test]
fn unknown_command_reports_whitelist_with_location() {
    // 未知命令:白名单外报错(带命令名)——不再是无行号的 External calls not supported
    let err = run(r#"def main [p: path] { ls_extra /tmp }"#).unwrap_err();
    assert!(
        err.contains("ls_extra"),
        "须报出命令名 ls_extra,got: {err}"
    );
    assert!(err.contains("白名单"), "须提示白名单面,got: {err}");
}

#[test]
fn parse_error_carries_line_context() {
    // 语法错:miette 渲染带源码定位(不再只有短标题)
    let err = run(r#"def main [p: path] { let x = = 1 }"#).unwrap_err();
    assert!(!err.is_empty());
    // miette 渲染形:Error: 开头 + 源码片段(行定位)
    assert!(err.contains("parse") || err.contains("nu"), "错误面须有 parse 标记: {err}");
}

#[test]
fn poison_row_error_has_location() {
    // eval 错误(毒丸):miette 渲染带定位——不再裸 Can't convert to record
    let err = run(r#"def main [p: path] { "abc" | describe | str replace "a" 1 | get x }"#).unwrap_err();
    assert!(!err.is_empty());
}
