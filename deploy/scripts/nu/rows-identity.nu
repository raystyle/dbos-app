# worker-shell 白名单脚本：行透传（E2E 冒烟 + 内联输入演示）
# 契约：`nu rows-identity.nu <job.json>`，job = {job_id, workflow_id, inputs: [path...], params}
# 产出：{rows: [...]}——params.rows 原样透传，或读输入文件透传
# 判例：容器 nu 0.101 无 `get -o`（0.104+ 形）——用 `in` 探键兼容
def main [job_path: path]: nothing -> string {
    let job = open $job_path
    let has_rows = ($job.params != null) and ("rows" in ($job.params | default {}))
    let rows = if $has_rows {
        $job.params.rows
    } else {
        $job.inputs | each {|f| {source: ($f | path basename), content: (open --raw $f)}}
    }
    {rows: $rows} | to json
}
