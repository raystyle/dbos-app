# worker-pipe 白名单脚本：silver 质量门——bronze payload 行 → silver 结构化行
# 契约：`nu silver-gate.nu <job.json>`
# 输入（params.rows）：bronze scan 出的行集 [{payload, _batch_id, _workflow_id, ...}]
#   （payload = 源记录的 JSON 字符串——bronze 原样契约）
# 产出：{rows: [{...源记录字段, _batch_id, _workflow_id}...]}——展开+清洗+契约断言
# 质量门（silver 层契约模板判例）：
#   1. payload 非 JSON 对象 → 行拒（毒丸单条处决，不牵连批）
#   2. 必填键缺失 → 行拒（断言列表进 params.required）
#   3. 展开+去信封：payload 字段升为列，保留 _batch_id/_workflow_id 血缘
#   4. string→typed 转换不在此做（schema 演进唯一地归 silver 表
#      update_schema——nu 只做行级清洗与拒收）
# 判例：缺键访问用 `in` 探测（nu 0.101 无 `get -o`，0.106+ 弃 `get -i`——
# 探测形两个方言都稳）
def safe-get [record: record, key: string] {
    if $key in $record { $record | get $key } else { null }
}

def main [job_path: path]: nothing -> string {
    let job = open $job_path
    let params = (safe-get $job params)
    let p = if $params == null { {} } else { $params }
    let required = (safe-get $p required)
    let req = if $required == null { [] } else { $required }

    let rows = (safe-get $p rows) | each {|r|
        # 1. payload 须可解析为 JSON 对象
        let parsed = try { $r.payload | from json } catch { null }
        let is_record = if $parsed == null { false } else { ($parsed | describe | str starts-with "record") }
        if $is_record == false {
            {__rejected: true, reason: "payload_not_object", _batch_id: (safe-get $r _batch_id | default "")}
        } else {
            # 2. 必填键断言
            let missing = $req | where {|k| ($k in $parsed) == false }
            if ($missing | length) > 0 {
                {__rejected: true, reason: ("missing:" + ($missing | str join ",")), _batch_id: (safe-get $r _batch_id | default "")}
            } else {
                # 3. 展开+血缘信封
                $parsed | upsert _batch_id (safe-get $r _batch_id | default "") | upsert _workflow_id (safe-get $r _workflow_id | default "")
            }
        }
    }
    {rows: $rows} | to json
}
