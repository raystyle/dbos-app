//! httpx 输出解析层：纯函数（strip_ansi / ScanRow::parse / summarize）。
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
}

impl ScanRow {
    /// httpx 行（ANSI 已剥）→ 结构化行。字段全非空（Basin Null 列判例：
    /// 缺失 title=""、rt_ms=0.0=未测）。
    pub fn parse(line: &str, job_id: &str, wf_id: &str) -> Self {
        let url = line.split(" [").next().unwrap_or("").trim().to_owned();
        let mut row = ScanRow {
            url, status: 0, title: String::new(), rt_ms: 0.0,
            techs: String::new(),
            job_id: job_id.to_owned(), workflow_id: wf_id.to_owned(),
        };
        for f in bracket_fields(line) {
            if is_status_field(&f) {
                // 单状态 "200" 或跟随链 "302,200"（-follow-redirects 输出
                // 各跳状态链）——终态=链末
                row.status = f.rsplit(',').next().and_then(|s| s.parse().ok()).unwrap_or(0);
            } else if let Some(ms) = parse_time_ms(&f) {
                row.rt_ms = ms;
            } else if f.contains(',') || f.contains("HTTP") {
                row.techs = f;
            } else if row.title.is_empty() && !f.trim().is_empty() {
                row.title = f;
            }
        }
        row
    }
}

/// 方括号段提取
fn bracket_fields(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut depth = 0;
    let mut cur = String::new();
    for c in line.chars() {
        match c {
            '[' => { depth += 1; cur.clear(); }
            ']' if depth > 0 => { depth -= 1; fields.push(cur.clone()); }
            _ if depth > 0 => cur.push(c),
            _ => {}
        }
    }
    fields
}

/// 状态字段：单状态 "200" 或跟随链 "302,200"（全数字逗号链）
fn is_status_field(f: &str) -> bool {
    !f.is_empty()
        && f.split(',').all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
}

/// httpx 响应时间字段两种单位（"821.654023ms" / "1.328358445s"）→ 毫秒。
fn parse_time_ms(f: &str) -> Option<f64> {
    f.strip_suffix("ms")
        .and_then(|t| t.parse::<f64>().ok())
        .or_else(|| f.strip_suffix('s').and_then(|t| t.parse::<f64>().ok()).map(|s| s * 1000.0))
}

/// httpx silent 输出带 ANSI 色码——入库前剥掉
pub fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for c2 in chars.by_ref() {
                if c2 == 'm' {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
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

    fn rows(body: &str) -> Vec<ScanRow> {
        body.lines().filter(|l| !l.trim().is_empty())
            .map(|l| ScanRow::parse(l, "j", "w")).collect()
    }

    #[test]
    fn row_parse_status_tech_time() {
        let body = "\
https://x.com [200] [X] [1.328358445s] [Cloudflare,HTTP/3,Arkose Labs]
https://example.com [200] [Example Domain] [821.654023ms] [Cloudflare,HTTP/3]
https://old.gov [403] [Forbidden]
";
        let rs = rows(body);
        assert_eq!(rs.len(), 3);
        let x = &rs[0];
        assert_eq!(x.url, "https://x.com");
        assert_eq!(x.status, 200);
        assert_eq!(x.title, "X");
        assert_eq!(x.rt_ms, 1328.358445);
        assert!(x.techs.contains("Arkose Labs"));
        assert_eq!(rs[2].rt_ms, 0.0); // 未测=0 判例
    }

    #[test]
    fn row_parse_follow_chain_status() {
        // -follow-redirects 输出：各跳状态链 [302,200]——终态=链末，
        // 勿误判为 techs（逗号判据的已知坑）
        let rs = rows("http://a.io:8787 [302,200] [ARTEX] [Nginx:1.24.0,Ubuntu]\n");
        let r = &rs[0];
        assert_eq!(r.status, 200);
        assert_eq!(r.title, "ARTEX");
        assert_eq!(r.techs, "Nginx:1.24.0,Ubuntu");
    }

    #[test]
    fn summarize_counts() {
        let s = summarize(&rows(
            "https://x.com [200] [X] [1.328358445s] [Cloudflare,HTTP/3]\nhttps://a.gov [403] [F]\n",
        ));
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
        let rs = rows(
            "https://x.com [200] [X] [1.328358445s] [Cloudflare,HTTP/3]\nhttps://a.gov [403] [F]\n",
        );
        let s = chunk_stat(&rs);
        assert_eq!(s.alive, 2);
        assert_eq!(s.status_codes.get("200"), Some(&1));
        assert_eq!(s.times, vec![1328.358445]);

        let rs2 = rows("https://b.io [200] [B] [821.654023ms] [Cloudflare,React]\n");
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

    #[test]
    fn ansi_stripped() {
        assert_eq!(strip_ansi("\x1b[32mok\x1b[0m"), "ok");
    }
}
