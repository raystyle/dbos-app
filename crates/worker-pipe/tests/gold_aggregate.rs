use std::time::Duration;

use worker_pipe_lib::nu_embed;

#[test]
fn gold_aggregate_groups_and_lineage() {
    let script =
        std::fs::read_to_string("../../deploy/scripts/nu/gold-aggregate.nu").unwrap();
    let dir = std::env::temp_dir().join("nu-gold-test");
    std::fs::create_dir_all(&dir).unwrap();
    let job_path = dir.join("job.json");
    let job = serde_json::json!({
        "job_id": "t1", "workflow_id": "w1", "inputs": [],
        "params": {
            "group_by": ["host"],
            "agg": {"port": "count", "url": "uniq"},
            "rows": [
                {"host": "a.example", "port": "443", "url": "https://a1", "_batch_id": "g1"},
                {"host": "a.example", "port": "8443", "url": "https://a2", "_batch_id": "g1"},
                {"host": "b.example", "port": "80", "url": "https://b1", "_batch_id": "g2"}
            ]
        },
    });
    std::fs::write(&job_path, serde_json::to_vec(&job).unwrap()).unwrap();
    let out = nu_embed::run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    let rows = parsed["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let a = &rows[0];
    assert_eq!(a["host"], "a.example");
    assert_eq!(a["port"], 2, "count 聚合");
    assert_eq!(a["url"], "https://a1,https://a2", "uniq 聚合");
    // 血缘:输入 batch 全集
    assert_eq!(a["_input_batches"], "g1,g2");
}

#[test]
fn gold_aggregate_empty_rows() {
    let script =
        std::fs::read_to_string("../../deploy/scripts/nu/gold-aggregate.nu").unwrap();
    let dir = std::env::temp_dir().join("nu-gold-test-empty");
    std::fs::create_dir_all(&dir).unwrap();
    let job_path = dir.join("job.json");
    let job = serde_json::json!({
        "job_id": "t2", "workflow_id": "w2", "inputs": [],
        "params": {"group_by": ["host"], "agg": {"port": "count"}, "rows": []},
    });
    std::fs::write(&job_path, serde_json::to_vec(&job).unwrap()).unwrap();
    let out = nu_embed::run_embedded(&script, &job_path, &job, Duration::from_secs(30)).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(parsed["rows"].as_array().unwrap().len(), 0);
}
