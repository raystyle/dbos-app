# 摄入清洗：html → {title, text}（stdout JSON；worker-downloader clean_pages 步调用）
# 判例：nu-lint 自动 fix 会把正则/替换串的引号剥成裸词（'&amp;'→& 语义坏）
# ——质量门只跑 check，禁 auto-fix
def main [job_path: path]: nothing -> string {  # job_path: 任务 JSON 路径（url/key/local_path）
    let job = open $job_path
    let html = open --raw $job.local_path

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

    {title: $title, text: $text, chars: ($text | str length)} | to json
}
