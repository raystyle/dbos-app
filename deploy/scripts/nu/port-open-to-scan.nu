# worker-shell 白名单脚本：DAG 首边——port-results(open) → scan 目标聚合
# 契约：`nu port-open-to-scan.nu <job.json>`
# 输入（topic_ref 形）：input-0000.json = port-results 行集
#   [{host, port, state, banner, ...}]
# 产出：{rows: [{targets: [...], rate, timeout_secs}]}——每行一个
#   http 扫描批任务（直 produce 到 http topic，worker-scan poller 接力；
#   workflow id 形 scan:http:0:N——与上游 scan:port:0:N 对仗成族）
# 聚合规则（owner 漏斗裁定）：端口扫描=快速确认开了没，开了才做服务
# 探测——open 且属 web 端口面才值得 http 探；每批 ≤100 目标（scan 块
# 粒度判例）
def main [job_path: path]: nothing -> string {
    let job = open $job_path
    let rows = open ($job.inputs | first)
    let web_ports = [80 443 8080 8443 8000 3000 5000 8888 9000 9090 8787]
    let targets = $rows
        | where state == open
        | where port in $web_ports
        | each {|r|
            let scheme = if $r.port in [443 8443] { "https" } else { "http" }
            $"($scheme)://($r.host):($r.port)"
        }
        | uniq
    # 批切：每 100 目标一行 scan 任务（块=检查点粒度判例；seq+skip/first
    # 形——group-by 聚形在 0.101 会拆字段，判例）
    let nb = (($targets | length) + 99) // 100
    let batches = if $nb == 0 {
        []
    } else {
        seq 0 ($nb - 1) | each {|i|
            {targets: ($targets | skip ($i * 100) | first 100), rate: 50, timeout_secs: 5}
        }
    }
    {rows: $batches} | to json
}
