//! 扫描统计层：ScanRow 定形 + 分块统计碎片聚合（行解析已随 httpx 淘汰）。
//!
//! 从 main.rs 拆出（文件尺寸门判例）：无 I/O、无 async，解析一次定形——
//! 消费侧（Avro 流/Polars）零解析。

use serde::{Deserialize, Serialize};

/// 汇总统计（随回执携带，Polars/人工可直读）
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ScanSummary {
    /// 状态码分布（"200" → count）
    pub status_codes: std::collections::BTreeMap<String, usize>,
    /// 技术栈提及数（httpx -tech-detect 输出的逗号拆分）
    pub techs: std::collections::BTreeMap<String, usize>,
    /// 响应时间（毫秒；extras 含 response-time 才有）分位数 [p50, p90, p99]
    pub response_ms: Option<[f64; 3]>,
    /// 标题抓到的目标（title 非空）计数
    pub titled: usize,
}

/// 结构化结果行（入流单元；解析一次定形——消费侧零解析）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanRow {
    pub url: String,
    pub status: i64,
    pub title: String,
    pub rt_ms: f64,
    pub techs: String,
    pub job_id: String,
    pub workflow_id: String,
    /// 内容归档键（content=false 时 ""，非空缺省判例）
    pub content_key: String,
    /// 内容字节数（未抓 0）
    pub content_len: i64,
}



/// 状态字段：单状态 "200" 或跟随链 "302,200"（全数字逗号链）
fn is_status_field(f: &str) -> bool {
    !f.is_empty()
        && f.split(',').all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
}



/// 汇总（回执携带）
pub fn summarize(rows: &[ScanRow]) -> ScanSummary {
    let mut s = ScanSummary::default();
    let mut times: Vec<f64> = Vec::new();
    for r in rows {
        *s.status_codes.entry(r.status.to_string()).or_insert(0) += 1;
        if !r.title.is_empty() {
            s.titled += 1;
        }
        if r.rt_ms > 0.0 {
            times.push(r.rt_ms);
        }
        if !r.techs.is_empty() {
            for t in r.techs.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                *s.techs.entry(t.to_owned()).or_insert(0) += 1;
            }
        }
    }
    s.response_ms = percentiles(&mut times);
    s
}

/// 分块统计碎片（逐块入流 step 的输出——小检查点，不背原始行）
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ChunkStat {
    /// 该块存活目标数
    pub alive: usize,
    pub status_codes: std::collections::BTreeMap<String, usize>,
    pub techs: std::collections::BTreeMap<String, usize>,
    pub titled: usize,
    /// 原始响应时间（毫秒；跨块取分位须全量，非块级分位合并）
    pub times: Vec<f64>,
}

/// 块行 → 统计碎片
pub fn chunk_stat(rows: &[ScanRow]) -> ChunkStat {
    let mut s = ChunkStat::default();
    for r in rows {
        s.alive += 1;
        *s.status_codes.entry(r.status.to_string()).or_insert(0) += 1;
        if !r.title.is_empty() {
            s.titled += 1;
        }
        if r.rt_ms > 0.0 {
            s.times.push(r.rt_ms);
        }
        if !r.techs.is_empty() {
            for t in r.techs.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                *s.techs.entry(t.to_owned()).or_insert(0) += 1;
            }
        }
    }
    s
}

/// 跨块碎片合并 → 回执汇总（times 全量取分位——分位数不可分位合并）
pub fn merge_stats(stats: &[ChunkStat]) -> ScanSummary {
    let mut s = ScanSummary::default();
    let mut times: Vec<f64> = Vec::new();
    for c in stats {
        for (k, v) in &c.status_codes {
            *s.status_codes.entry(k.clone()).or_insert(0) += v;
        }
        for (k, v) in &c.techs {
            *s.techs.entry(k.clone()).or_insert(0) += v;
        }
        s.titled += c.titled;
        times.extend(c.times.iter().copied());
    }
    s.response_ms = percentiles(&mut times);
    s
}

/// 分位数 [p50, p90, p99]（空=未测）
fn percentiles(times: &mut Vec<f64>) -> Option<[f64; 3]> {
    if times.is_empty() {
        return None;
    }
    times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let pick = |q: f64| times[(q * (times.len() - 1) as f64).round() as usize];
    Some([pick(0.50), pick(0.90), pick(0.99)])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(url: &str, status: i64, title: &str, rt_ms: f64, techs: &str) -> ScanRow {
        ScanRow {
            url: url.into(), status, title: title.into(), rt_ms,
            techs: techs.into(), job_id: "j".into(), workflow_id: "w".into(),
            content_key: String::new(), content_len: 0,
        }
    }



    #[test]
    fn summarize_counts() {
        let s = summarize(&[
            row("https://x.com", 200, "X", 1328.358445, "Cloudflare,HTTP/3"),
            row("https://a.gov", 403, "F", 0.0, ""),
        ]);
        assert_eq!(s.status_codes.get("200"), Some(&1));
        assert_eq!(s.status_codes.get("403"), Some(&1));
        assert_eq!(s.techs.get("Cloudflare"), Some(&1));
        assert_eq!(s.titled, 2);
        assert_eq!(s.response_ms.unwrap()[0], 1328.358445);
    }

    #[test]
    fn summarize_empty_is_default() {
        assert!(summarize(&[]).response_ms.is_none());
    }

    #[test]
    fn chunk_stat_and_merge() {
        let rs = [
            row("https://x.com", 200, "X", 1328.358445, "Cloudflare,HTTP/3"),
            row("https://a.gov", 403, "F", 0.0, ""),
        ];
        let s = chunk_stat(&rs);
        assert_eq!(s.alive, 2);
        assert_eq!(s.status_codes.get("200"), Some(&1));
        assert_eq!(s.times, vec![1328.358445]);

        let rs2 = [row("https://b.io", 200, "B", 821.654023, "Cloudflare,React")];
        let merged = merge_stats(&[s, chunk_stat(&rs2)]);
        // times 全量取分位：两块三时值 821ms/1328ms/0 里只算 >0 的两条
        assert_eq!(merged.status_codes.get("200"), Some(&2));
        assert_eq!(merged.status_codes.get("403"), Some(&1));
        assert_eq!(merged.techs.get("Cloudflare"), Some(&2));
        let [p50, _, _] = merged.response_ms.unwrap();
        assert!((p50 - 1328.358445).abs() < 0.01 || (p50 - 821.654).abs() < 0.01);
    }

    #[test]
    fn merge_empty_stats_is_default() {
        assert!(merge_stats(&[]).response_ms.is_none());
        assert!(merge_stats(&[ChunkStat::default()]).response_ms.is_none());
    }

}
