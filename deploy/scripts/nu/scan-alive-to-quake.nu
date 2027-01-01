# worker-pipe 白名单脚本：DAG 第二边——scan-results(存活) → quake 圈定
# 契约：`nu scan-alive-to-quake.nu <job.json>`
# 输入（TableRef 形）：input-0000.json = bronze/scan_results 行集
#   [{payload: "<JSON 字符串>", ...}]（bronze 原样契约——源记录是
#   payload 列的 JSON 字符串，消费面展开；silver-gate.nu 同形判例）
# 产出：{rows: [{query, ips, latest}...]}——每行一个 quake 圈定任务
#   （run_pipe 的 enqueue 门直投 quake queue；行形对 worker-quake 的
#   BatchInput.jobs 元素负责——query:"*" + ips 圈存活 IP 集）
# 聚合规则（fleet-backlog dag-edge-scan-quake 判例）：http 探测=存活
# 确认——存活且 2xx/3xx 才值得 quake 富化；每批 ≤100 IP（quake
# ip_list 块粒度判例）；实探存活自动进 quake 管道，宽表富化率随每轮
# 实探爬升（66.2% 基线）。
# 判例：缺键访问 `in` 探测（0.101 无 get -o，0.106+ 弃 get -i——双
# 方言稳）；批切 seq + skip/first 形（100 IP/批；group-by 聚形拆字段）；
# split row 是 0.101 的字符串切分形（str split 子命令）。
# nu-lint 判例：lint.sh 只 check 禁 fix（auto-fix 剥正则引号语义坏）。
def safe-get [record: record, key: string]: nothing -> any {
    if $key in $record { $record | get $key } else { null }
}

# main 入口：job.json 路径进，行集批切 JSON 出
def main [
    job_path: path  # job manifest（inputs[0] = scan_results 行集文件）
]: nothing -> string {
    let job = open $job_path
    let rows = open ($job.inputs | first)
    let params = (safe-get $job params)
    let p = if $params == null { {} } else { $params }
    let bs = (safe-get $p batch_size)
    let batch_size = if $bs == null { 100 } else { $bs }

    # bronze 原样展开：payload JSON 字符串 → 源记录行（毒行拒收——
    # 单条处决不牵连批；try/catch + record describe 断言——payload 解析
    # 出非 record（数字/裸串恰好合法 JSON）同样拒收）
    let expanded = $rows
        | each {|r|
            let raw = (safe-get $r payload)
            let parsed = try { $raw | from json } catch { null }
            let is_record = if $parsed == null {
                false
            } else {
                ($parsed | describe | str starts-with "record")
            }
            if $is_record {
                $parsed
            } else {
                {__rejected: true}
            }
        }
        | where {|r| (safe-get $r __rejected) != true}

    # 存活行：status 2xx/3xx——http 探活的存活确认面
    let alive_urls = $expanded
        | where {|r|
            let s = (safe-get $r status)
            let code = if $s == null { 0 } else { $s | into int }
            $code >= 200 and $code < 400
        }
        | each {|r| (safe-get $r url)}
        | uniq

    # host 提取：去 scheme、去 path，保 host（端口面 quake query 自管）
    let hosts = $alive_urls
        | each {|u| $u | str replace -r '^https?://' '' | str replace -r '/.*$' ''}

    # 裸 IPv4 过滤（quake ip_list 只收 IP；域名面 quake query 自管）：
    # 四段 + 每段 0-255（into int 失败 = 非数字段——try/catch 处决）
    let ips = $hosts
        | each {|h| $h | str replace -r ':.*$' ''}
        | where {|ip|
            try {
                let segs = ($ip | split row ".")
                ($segs | length) == 4 and ($segs | all {|s|
                    let n = ($s | into int)
                    $n >= 0 and $n < 256
                })
            } catch { false }
        }
        | uniq

    let n = $ips | length
    let nb = ($n + $batch_size - 1) // $batch_size
    let batches = if $nb == 0 {
        []
    } else {
        seq 1 $nb
        | each {|i|
            {
                query: "*",
                ips: ($ips | skip (($i - 1) * $batch_size) | first $batch_size),
                latest: true
            }
        }
    }
    {rows: $batches} | to json
}
