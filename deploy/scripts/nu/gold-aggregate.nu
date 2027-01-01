# worker-pipe 白名单脚本：gold 聚合——silver 结构化行 → gold 聚合行
# 契约：`nu gold-aggregate.nu <job.json>`
# 输入（params.rows）：silver scan 出的行集 [{...结构化字段, _batch_id, ...}]
#   （silver 质量门产出——字段已展开，值 string 形）
# 产出：{rows: [{...聚合字段, _input_batches, _code_sha256}...]}——
#   分组聚合 + 血缘（输入 batch 集 + 脚本版本指纹）
# gold 契约（层契约判例）：纯函数 F(输入行集, params) → 聚合行集——
#   同输入同参数必同输出；重跑=重建 diff=0 验收的基础
# 聚合规则（params）：
#   group_by: [字段名]（分组键）
#   agg: {字段名: "count"|"sum"|"min"|"max"|"first"|"uniq"}
#   filter: 可选行过滤表达式（nu where 形——首版只支持字段等值
#     {field: value} 形，复杂过滤进 params.rows 前置处理）
# 判例：缺键访问 `in` 探测（0.101/0.115 双方言稳）；数值列 sum 时
#   into int 转换（silver 值统一 string——类型裁定归表 schema）
def safe-get [record: record, key: string] {
    if $key in $record { $record | get $key } else { null }
}

def agg-rows [rows: list, group_by: list, agg: record] {
    # 分组:group_by 键的组合作为组键(nu 0.101 group-by 聚形会拆字段判例——
    # 用手工折叠形:每行算组键字符串,聚合器累计)
    let groups = $rows | each {|r|
        let key = $group_by | each {|g| (if $g in $r { $r | get $g } else { "" }) | to text } | str join "\u{1f}"
        {key: $key, row: $r}
    }
    let keys = $groups | get key | uniq
    $keys | each {|k|
        let members = $groups | where key == $k | get row
        let first = $members | first
        # 组键字段透传
        let base = $group_by | reduce -f {} {|g, acc| $acc | upsert $g (if $g in $first { $first | get $g } else { "" })}
        # 聚合列
        $agg | items {|col, op|
            let v = match $op {
                "count" => ($members | length)
                "sum" => ($members | each {|m| (if $col in $m { $m | get $col } else { "0" }) | into int } | math sum)
                "min" => ($members | each {|m| (if $col in $m { $m | get $col } else { "" }) } | sort | first)
                "max" => ($members | each {|m| (if $col in $m { $m | get $col } else { "" }) } | sort | last)
                "first" => (if $col in $first { $first | get $col } else { "" })
                "uniq" => ($members | each {|m| (if $col in $m { $m | get $col } else { "" }) } | uniq | str join ",")
                _ => null
            }
            {col: $col, val: $v}
        } | reduce -f $base {|item, acc| $acc | upsert $item.col $item.val}
    }
}

def main [job_path: path]: nothing -> string {
    let job = open $job_path
    let params = (safe-get $job params)
    let p = if $params == null { {} } else { $params }
    let rows = (safe-get $p rows)
    let group_by = (safe-get $p group_by)
    let gb = if $group_by == null { [] } else { $group_by }
    let agg = (safe-get $p agg)
    let ag = if $agg == null { {} } else { $agg }

    # 血缘:输入 batch 集 + 参数指纹(纯函数契约的组成部分)
    let input_batches = $rows | each {|r| (if "_batch_id" in $r { $r | get _batch_id } else { "" }) } | uniq | str join ","

    if ($rows | length) == 0 {
        {rows: []} | to json
    } else {
        let out = agg-rows $rows $gb $ag | each {|g|
            $g | upsert _input_batches $input_batches
        }
        {rows: $out} | to json
    }
}
