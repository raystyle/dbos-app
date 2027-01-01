# worker-pipe 白名单脚本：行过滤——通用清洗族的参数化过滤
# 契约：`nu rows-filter.nu <job.json>`
# 输入（params.rows）：行集；params.where：字段等值/包含断言
#   {field: value}          → 字段等值保留
#   {field: {contains: v}}  → 字符串包含保留
#   {field: {ne: v}}        → 不等值保留
# 产出：{rows: [通过行...]}
# 用途：silver 产线前的轻量行裁剪（重清洗仍走 silver-gate 质量门）
def safe-get [record: record, key: string] {
    if $key in $record { $record | get $key } else { null }
}

def match-cond [actual, cond] {
    if ($cond | describe | str starts-with "record") {
        # 复合条件
        let has_contains = "contains" in $cond
        let has_ne = "ne" in $cond
        if $has_contains {
            let a = ($actual | to text)
            ($a | str contains ($cond | get contains))
        } else if $has_ne {
            ($actual | to text) != ($cond | get ne | to text)
        } else {
            true
        }
    } else {
        ($actual | to text) == ($cond | to text)
    }
}

def main [job_path: path]: nothing -> string {
    let job = open $job_path
    let params = (safe-get $job params)
    let p = if $params == null { {} } else { $params }
    let rows = (safe-get $p rows)
    let where = (safe-get $p where)
    let w = if $where == null { {} } else { $where }

    let out = $rows | where {|r|
        $w | items {|field, cond|
            let actual = (safe-get $r $field)
            match-cond $actual $cond
        } | all {|x| $x == true }
    }
    {rows: $out} | to json
}
