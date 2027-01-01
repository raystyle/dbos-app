use std::time::Duration;

use worker_pipe_lib::nu_embed;

/// dag-edge-scan-quake 判例验收：bronze/scan_results 行集（payload
/// 原样形）→ 展开存活 IP 批切 → quake 圈定任务行（query:"*" + ips
/// 100/批）。每测试独立目录（判例：同路径串行残留——分目录隔离）。
fn run_scan_alive(tag: &str, rows: serde_json::Value) -> serde_json::Value {
    let script =
        std::fs::read_to_string("../../deploy/scripts/nu/scan-alive-to-quake.nu").unwrap();
    let dir = std::env::temp_dir().join(format!("nu-scan-alive-{tag}"));
    std::fs::create_dir_all(&dir).unwrap();
    let input_path = dir.join("input-0000.json");
    std::fs::write(&input_path, serde_json::to_vec(&rows).unwrap()).unwrap();
    let job_path = dir.join("job.json");
    let job = serde_json::json!({
        "job_id": "t1", "workflow_id": "w1",
        "inputs": [input_path.to_string_lossy()],
        "params": null,
    });
    std::fs::write(&job_path, serde_json::to_vec(&job).unwrap()).unwrap();
    let out = nu_embed::run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();
    serde_json::from_str(out.trim()).unwrap()
}

/// bronze 原样行：payload 是 JSON 字符串（worker-http 判例形）
fn bronze_row(url: &str, status: i64) -> serde_json::Value {
    serde_json::json!({
        "payload": serde_json::to_string(&serde_json::json!({
            "url": url, "status": status, "title": "t", "rt_ms": 1.0,
            "techs": "", "job_id": "j", "workflow_id": "w"
        })).unwrap(),
        "_batch_id": "b", "_source": "http"
    })
}

#[test]
fn scan_alive_batches_alive_ips() {
    // 三行存活（两同 host 不同端口→去重后 2 IP）+ 一行 404 拒
    let rows = serde_json::json!([
        bronze_row("http://1.2.3.4:8080/a", 200),
        bronze_row("https://5.6.7.8/b", 301),
        bronze_row("http://5.6.7.8:443/c", 200),
        bronze_row("http://9.9.9.9/", 404)
    ]);
    let parsed = run_scan_alive("batch", rows);
    let batches = parsed["rows"].as_array().unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0]["query"], "*");
    let ips = batches[0]["ips"].as_array().unwrap();
    assert_eq!(ips.len(), 2);
    assert!(ips.contains(&serde_json::json!("1.2.3.4")));
    assert!(ips.contains(&serde_json::json!("5.6.7.8")));
    assert_eq!(batches[0]["latest"], true);
}

#[test]
fn scan_alive_empty_when_no_alive() {
    let rows = serde_json::json!([
        bronze_row("http://9.9.9.9/", 500),
        bronze_row("http://8.8.8.8/", 404)
    ]);
    let parsed = run_scan_alive("empty", rows);
    assert_eq!(parsed["rows"].as_array().unwrap().len(), 0);
}

#[test]
fn scan_alive_poison_payload_rejected_not_fatal() {
    // 毒 payload（非 JSON）单条处决不牵连批
    let rows = serde_json::json!([
        {"payload": "not json at all", "_batch_id": "b"},
        bronze_row("http://3.3.3.3/", 200)
    ]);
    let parsed = run_scan_alive("poison", rows);
    let batches = parsed["rows"].as_array().unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0]["ips"].as_array().unwrap().len(), 1);
}

#[test]
fn scan_alive_splits_batches_at_100() {
    let rows: Vec<serde_json::Value> = (0..150)
        .map(|i| {
            bronze_row(
                &format!("http://10.0.{}.{}:80/", i / 256 % 256, i % 256),
                200,
            )
        })
        .collect();
    let parsed = run_scan_alive("split", serde_json::Value::Array(rows));
    let batches = parsed["rows"].as_array().unwrap();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0]["ips"].as_array().unwrap().len(), 100);
    assert_eq!(batches[1]["ips"].as_array().unwrap().len(), 50);
}
