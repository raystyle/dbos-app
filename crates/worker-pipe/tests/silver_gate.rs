use std::time::Duration;

use worker_pipe_lib::nu_embed;

#[test]
fn silver_gate_passes_valid_rows() {
    let script = std::fs::read_to_string(
        "../../deploy/scripts/nu/silver-gate.nu",
    )
    .unwrap();
    let dir = std::env::temp_dir().join("nu-silver-test-valid");
    std::fs::create_dir_all(&dir).unwrap();
    let job_path = dir.join("job.json");
    let job = serde_json::json!({
        "job_id": "t1", "workflow_id": "w1", "inputs": [],
        "params": {
            "required": ["url", "status"],
            "rows": [
                {"payload": "{\"url\": \"https://a.example\", \"status\": 200}", "_batch_id": "b1", "_workflow_id": "w1"},
                {"payload": "{\"url\": \"https://b.example\", \"status\": 404}", "_batch_id": "b1", "_workflow_id": "w1"}
            ]
        },
    });
    std::fs::write(&job_path, serde_json::to_vec(&job).unwrap()).unwrap();
    let out = nu_embed::run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    let rows = parsed["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["url"], "https://a.example");
    assert_eq!(rows[0]["_batch_id"], "b1");
    assert!(rows[0].get("__rejected").is_none());
}

#[test]
fn silver_gate_rejects_poison_and_missing() {
    let script = std::fs::read_to_string(
        "../../deploy/scripts/nu/silver-gate.nu",
    )
    .unwrap();
    let dir = std::env::temp_dir().join("nu-silver-test-reject");
    std::fs::create_dir_all(&dir).unwrap();
    let job_path = dir.join("job.json");
    let job = serde_json::json!({
        "job_id": "t2", "workflow_id": "w2", "inputs": [],
        "params": {
            "required": ["url", "status"],
            "rows": [
                {"payload": "not json at all", "_batch_id": "b2", "_workflow_id": "w2"},
                {"payload": "{\"url\": \"https://c.example\"}", "_batch_id": "b2", "_workflow_id": "w2"},
                {"payload": "{\"url\": \"https://d.example\", \"status\": 301}", "_batch_id": "b2", "_workflow_id": "w2"}
            ]
        },
    });
    std::fs::write(&job_path, serde_json::to_vec(&job).unwrap()).unwrap();
    let out = nu_embed::run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    let rows = parsed["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    // 毒丸（非 JSON）：单条处决不牵连批
    assert_eq!(rows[0]["__rejected"], true);
    assert_eq!(rows[0]["reason"], "payload_not_object");
    // 缺必填键 status：拒 + 断言指名
    assert_eq!(rows[1]["__rejected"], true);
    assert_eq!(rows[1]["reason"], "missing:status");
    // 好行透传 + 血缘信封
    assert_eq!(rows[2]["url"], "https://d.example");
    assert!(rows[2].get("__rejected").is_none());
}
