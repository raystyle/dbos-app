# worker-shell 白名单脚本：html → {title, text} 行（cleaner 清洗任务迁移形）
# 契约：`nu html-to-text.nu <job.json>`，job = {job_id, workflow_id, inputs: [path...], params}
# 产出：{rows: [{source, title, text, chars}...]}——每输入文件一行
# 判例（cleaner 继承）：nu-lint auto-fix 会剥正则引号成裸词——质量门只跑 check
def main [job_path: path]: nothing -> string {
    let job = open $job_path
    let rows = $job.inputs | each {|f|
        let html = open --raw $f
        let title = if ($html | parse --regex '<title[^>]*>(?P<t>[^<]*)</title>' | length) > 0 {
            $html | parse --regex '<title[^>]*>(?P<t>[^<]*)</title>' | first | get t | str trim
        } else {
            ''
        }
        let text = $html
            | str replace --all --regex '(?s)<script[^>]*>.*?</script>' ' '
            | str replace --all --regex '(?s)<style[^>]*>.*?</style>' ' '
            | str replace --all --regex '(?s)<!--.*?-->' ' '
            | str replace --all --regex '<br[^>]*>' "\n"
            | str replace --all --regex '</p>' "\n"
            | str replace --all --regex '</div>' "\n"
            | str replace --all --regex '(?s)<[^>]+>' ' '
            | str replace --all --regex '&nbsp;' ' '
            | str replace --all --regex '&amp;' '&'
            | str replace --all --regex '&lt;' '<'
            | str replace --all --regex '&gt;' '>'
            | str replace --all --regex '&quot;' '"'
            | str replace --all --regex '&#39;' "'"
            | str replace --all --regex '\r' ''
            | str replace --all --regex '\n{3,}' "\n\n"
            | str replace --all --regex '[ \t]{2,}' ' '
            | str trim
        {source: ($f | path basename), title: $title, text: $text, chars: ($text | str length)}
    }
    {rows: $rows} | to json
}
